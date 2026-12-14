"use client";

import { useEffect, useRef } from "react";
import type { ComparedSeries } from "../domain/comparison";
import { number } from "../domain/numbers";
import { chartInspector, drawLine, label, node } from "./chart-rendering";
import { niceScale } from "./chart-axes";

/** Approved comparison line geometry with a common normalized monthly base. */
export function ComparisonChart({ items, mode }: { items: ComparedSeries[]; mode: string }) {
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
  }, [items, mode]);
  return <div className="plot" ref={host} data-chart="comparison" />;
}

function riskPlot(plot: HTMLElement, items: ComparedSeries[]) {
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
  horizontal.ticks.forEach((value) =>
    svg.append(label(x(value), height - 22, number(value, horizontal.digits) + "%", { anchor: value === 0 ? "start" : value === horizontal.maximum ? "end" : "middle" })),
  );
  svg.append(label(right, height - 5, "volatilidade anual →", { anchor: "end", sans: true }));
  svg.append(label(left + 4, 14, "↑ variação no período", { sans: true }));
  riskMarks(svg, items, { x, y, left, right, bottom });
  plot.replaceChildren(svg);
  chartInspector(plot, svg, {
    width,
    left,
    right,
    top,
    bottom,
    x: (index) => x(items[index].volatility),
    count: items.length,
    name: "Risco contra variação",
    describe: (index) => `<b>${items[index].name}</b><span>Variação ${number(items[index].total)}%</span><span>Volatilidade anual ${number(items[index].volatility)}%</span>`,
  });
}

function riskMarks(svg: SVGSVGElement, items: ComparedSeries[], frame: { x: (value: number) => number; y: (value: number) => number; left: number; right: number; bottom: number }) {
  const occupied: { left: number; right: number; y: number }[] = [];
  items.forEach((item) => {
    const pointX = frame.x(item.volatility);
    const pointY = frame.y(item.total);
    const flip = pointX > frame.left + (frame.right - frame.left) * 0.7;
    let labelY = pointY + 4;
    const labelX = pointX + (flip ? -12 : 12);
    const textWidth = item.name.length * 7;
    const labelLeft = flip ? labelX - textWidth : labelX;
    const touching = occupied.some((box) => labelLeft < box.right + 4 && labelLeft + textWidth > box.left - 4 && Math.abs(labelY - box.y) < 20);
    if (touching) labelY += labelY > frame.bottom - 24 ? -24 : 24;
    occupied.push({ left: labelLeft, right: labelLeft + textWidth, y: labelY });
    svg.append(node("circle", { cx: pointX, cy: pointY, r: 8, fill: "var(--d-surface)" }));
    svg.append(node("circle", { cx: pointX, cy: pointY, r: 6, fill: item.color }));
    svg.append(label(labelX, labelY, item.name, { anchor: flip ? "end" : "start", sans: true, strong: true, size: 12.5 }));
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
