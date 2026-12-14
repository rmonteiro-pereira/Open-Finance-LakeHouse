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

function riskMarks(
  svg: SVGSVGElement,
  items: (ComparedSeries & { total: number; volatility: number })[],
  frame: { x: (value: number) => number; y: (value: number) => number; left: number; right: number; bottom: number },
) {
  const occupied: DOMRect[] = [];
  items.forEach((item) => {
    const pointX = frame.x(item.volatility);
    const pointY = frame.y(item.total);
    const flip = pointX > frame.left + (frame.right - frame.left) * 0.7;
    let labelY = pointY + 4;
    const labelX = pointX + (flip ? -12 : 12);
    const mark = label(labelX, labelY, item.name, { anchor: flip ? "end" : "start", sans: true, strong: true, size: 12.5 });
    svg.append(mark);
    let bounds = mark.getBBox();
    while (occupied.some((box) => bounds.x < box.x + box.width + 4 && bounds.x + bounds.width > box.x - 4 && bounds.y < box.y + box.height + 4 && bounds.y + bounds.height > box.y - 4)) {
      labelY += pointY > frame.bottom - 48 ? -20 : 20;
      mark.setAttribute("y", String(labelY));
      bounds = mark.getBBox();
    }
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
