"use client";

import { useEffect, useRef } from "react";
import type { ComparedSeries } from "../domain/comparison";
import { number } from "../domain/numbers";
import { chartInspector, drawLine, label, node } from "./chart-rendering";
import { niceScale } from "./chart-axes";

/** Approved comparison line geometry with a common normalized monthly base. */
export function ComparisonChart({ items, mode, highlight }: { items: ComparedSeries[]; mode: string; highlight: string }) {
  const host = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!host.current) return;
    const plot = host.current;
    function draw() {
      const variation = mode === "Variação %";
      drawLine(
        plot,
        items.map((item) => ({
          key: item.key,
          name: item.name,
          color: item.color,
          rows: item.points.map(([date, value]) => [date, variation ? value - 100 : value]),
          format: (value) => number(value) + (variation ? "%" : ""),
        })),
        {
          height: window.innerWidth < 600 ? 280 : 380,
          focus: highlight,
          baseline: variation ? 0 : 100,
          nonnegative: !variation,
          tickStep: !variation && items.every((item) => Math.max(...item.points.map((point) => point[1])) - Math.min(...item.points.map((point) => point[1])) < 80) ? 20 : undefined,
        },
      );
    }
    const observer = new ResizeObserver(draw);
    observer.observe(plot);
    draw();
    return () => observer.disconnect();
  }, [items, mode, highlight]);
  return <div className="plot" ref={host} data-chart="comparison" />;
}

function riskPlot(plot: HTMLElement, candidates: ComparedSeries[]) {
  const items = candidates.filter((item): item is ComparedSeries & { total: number; volatility: number } => item.total !== null && item.volatility !== null);
  if (!items.length) {
    plot.textContent = "dados insuficientes";
    return;
  }
  const width = plot.clientWidth;
  const height = 300;
  const left = 52;
  const right = width - 16;
  const top = 24;
  const bottom = height - 40;
  const vertical = niceScale(
    items.map((item) => item.total),
    { zero: true },
  );
  const horizontal = niceScale(
    items.map((item) => item.volatility),
    { zero: true, nonnegative: true },
  );
  const x = (value: number) => left + (value / horizontal.maximum) * (right - left);
  const y = (value: number) => top + (1 - (value - vertical.minimum) / (vertical.maximum - vertical.minimum)) * (bottom - top);
  const svg = node("svg", { width, height, viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": "Variação e volatilidade anual por série" });
  vertical.ticks.forEach((value) => {
    svg.append(node("line", { x1: left, x2: right, y1: y(value), y2: y(value), stroke: value === 0 ? "var(--d-axis)" : "var(--d-grid)" }));
    svg.append(label(left - 6, y(value) + 4, number(value, vertical.digits) + "%", { anchor: "end" }));
  });
  horizontal.ticks
    .filter((_, index) => width >= 500 || index % 2 === 0)
    .forEach((value) => svg.append(label(x(value), height - 22, number(value, horizontal.digits) + "%", { anchor: value === 0 ? "start" : value === horizontal.maximum ? "end" : "middle" })));
  svg.append(label(right, height - 5, "volatilidade anual →", { anchor: "end", sans: true }));
  svg.append(label(left + 4, 14, "↑ variação no período", { sans: true }));
  plot.replaceChildren(svg);
  riskMarks(svg, items, { x, y, left, right, bottom });
  chartInspector(plot, svg, {
    width,
    left,
    right,
    top,
    bottom,
    x: (index) => x(items[index].volatility),
    count: items.length,
    name: "Risco contra variação",
    describe: (index) => [{ text: items[index].name, strong: true }, { text: `Variação ${number(items[index].total)}%` }, { text: `Volatilidade anual ${number(items[index].volatility)}%` }],
  });
}

type Box = { x: number; y: number; width: number; height: number };

const labelGap = 6;

function boxesTouch(first: Box, second: Box): boolean {
  const apartHorizontally = first.x > second.x + second.width + labelGap || first.x + first.width < second.x - labelGap;
  const apartVertically = first.y > second.y + second.height + labelGap || first.y + first.height < second.y - labelGap;
  return !apartHorizontally && !apartVertically;
}

/** A leader line is checked at small steps, which is enough for lines a few dozen pixels long. */
function lineCrosses(box: Box, fromX: number, fromY: number, toX: number, toY: number): boolean {
  const steps = 12;
  for (let step = 0; step <= steps; step += 1) {
    const share = step / steps;
    const pointX = fromX + (toX - fromX) * share;
    const pointY = fromY + (toY - fromY) * share;
    const inside = pointX >= box.x - 2 && pointX <= box.x + box.width + 2 && pointY >= box.y - 2 && pointY <= box.y + box.height + 2;
    if (inside) return true;
  }
  return false;
}

type Placement = { x: number; y: number; anchor: "start" | "end" };

/**
 * Places to try for a name, nearest first: beside the dot, then further up and down, on the preferred side
 * (away from the right edge) and then on the other side. Names stay inside the plot.
 */
function labelPlacements(pointX: number, pointY: number, frame: { left: number; right: number; bottom: number }): Placement[] {
  const preferEnd = pointX > frame.left + (frame.right - frame.left) * 0.7;
  const sides: Placement["anchor"][] = preferEnd ? ["end", "start"] : ["start", "end"];
  const placements: Placement[] = [];
  for (let distance = 0; distance <= 160; distance += 20) {
    const offsets = distance === 0 ? [0] : [distance, -distance];
    for (const offset of offsets) {
      for (const anchor of sides) {
        const y = pointY + 4 + offset;
        if (y < 24 || y > frame.bottom) continue;
        placements.push({ x: pointX + (anchor === "end" ? -12 : 12), y, anchor });
      }
    }
  }
  return placements;
}

function moveLabel(mark: SVGTextElement, placement: Placement) {
  mark.setAttribute("x", String(placement.x));
  mark.setAttribute("y", String(placement.y));
  mark.setAttribute("text-anchor", placement.anchor);
}

function placementBlocked(bounds: Box, placement: Placement, pointX: number, pointY: number, others: Box[]): boolean {
  const besideDot = placement.y === pointY + 4;
  // A dot sitting on this one cannot be avoided by the leader line, so only the name has to clear it.
  const underPoint = (box: Box) => pointX >= box.x && pointX <= box.x + box.width && pointY >= box.y && pointY <= box.y + box.height;
  const leaderCrosses = (box: Box) => !besideDot && !underPoint(box) && lineCrosses(box, pointX, pointY, placement.x, placement.y - 4);
  return others.some((box) => boxesTouch(bounds, box) || leaderCrosses(box));
}

function riskMarks(
  svg: SVGSVGElement,
  items: (ComparedSeries & { total: number; volatility: number })[],
  frame: { x: (value: number) => number; y: (value: number) => number; left: number; right: number; bottom: number },
) {
  // Points are reserved first so that no name or leader line lands on another series' dot.
  const occupied: Box[] = items.map((item) => ({ x: frame.x(item.volatility) - 8, y: frame.y(item.total) - 8, width: 16, height: 16 }));
  items.forEach((item, index) => {
    const pointX = frame.x(item.volatility);
    const pointY = frame.y(item.total);
    const others = occupied.filter((_, position) => position !== index);
    const mark = label(pointX, pointY, item.name, { sans: true, strong: true, size: 12.5 });
    svg.append(mark);
    const placement = labelPlacements(pointX, pointY, frame).find((candidate) => {
      moveLabel(mark, candidate);
      return !placementBlocked(mark.getBBox(), candidate, pointX, pointY, others);
    });
    const chosen = placement ?? labelPlacements(pointX, pointY, frame)[0];
    moveLabel(mark, chosen);
    const bounds: Box = mark.getBBox();
    const labelY = chosen.y;
    const labelX = chosen.x;
    occupied.push(bounds);
    if (labelY !== pointY + 4) svg.append(node("line", { x1: pointX, y1: pointY, x2: labelX, y2: labelY - 4, stroke: item.color, "stroke-width": 1 }));
    svg.append(node("circle", { cx: pointX, cy: pointY, r: 8, fill: "var(--d-surface)" }));
    svg.append(node("circle", { cx: pointX, cy: pointY, r: 6, fill: item.color }));
  });
}

/** Approved risk marks computed from the displayed comparison period. */
export function ComparisonRisk({ items }: { items: ComparedSeries[] }) {
  const host = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!host.current) return;
    const plot = host.current;
    const observer = new ResizeObserver(() => riskPlot(plot, items));
    observer.observe(plot);
    riskPlot(plot, items);
    return () => observer.disconnect();
  }, [items]);
  return <div className="plot" ref={host} data-chart="risk" />;
}
