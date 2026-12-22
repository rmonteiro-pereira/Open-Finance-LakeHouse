import type { Point } from "../domain/numbers";
import { axisTickDigits, formatValue, number, dateLabel } from "../domain/numbers";
import type { CycleMark, SeriesChartSettings } from "./chart-settings";
import { nearestDotIndex, nearestPointIndex, type ThinnedFrom } from "../domain/chart-line";
import { labelShape, shape, type LabelSettings, type Shape } from "./chart-shapes";
import { niceScale, dateAxisTicks, drawDateAxis, clipRowsToDomain, valueAtDate, drawEndLabels, drawCycleMarks, type DateAxis } from "./chart-axes";

/** One line in the approved SVG renderer. */
export type RenderLine = {
  key: string;
  name: string;
  endLabel?: string;
  endLabelAtPoint?: boolean;
  rows: Point[];
  color: string;
  format: (value: number) => string;
  precise?: (value: number) => string;
  stepped?: boolean;
  thinnedFrom?: ThinnedFrom;
};
/** Shared geometry for labels and cycle marks. */
export type Geometry = { xDate: (date: string) => number; y: (value: number) => number; left: number; right: number; top: number; bottom: number; phone: boolean };
export type DrawOptions = {
  focus?: string;
  tickStep?: number;
  height?: number;
  left?: number;
  marks?: CycleMark[];
  zero?: boolean;
  small?: boolean;
  nonnegative?: boolean;
  baseline?: number;
  band?: boolean;
  axis?: (value: number, digits: number, step: number) => string;
  dateAxis?: DateAxis;
  dateDomain?: [string, string];
  endLabelGap?: number;
  unavailableLabel?: string;
};
type TooltipText = { text: string; strong?: boolean; color?: string };
type Inspector = {
  width: number;
  top: number;
  bottom: number;
  x: (index: number) => number;
  count: number;
  /** Where each value sits, when the chart is a scatter of dots instead of values in order from left to right. */
  dots?: { x: number; y: number }[];
  name: string;
  describe: (index: number) => TooltipText[];
};
/** A described line chart, the left and right ends of its axes, and what its tooltip needs. */
export type LineDrawing = { svg: Shape; left: number; right: number; inspector: Inspector };
/** Below this plot width the chart drops the names at the end of its lines. */
export const PHONE_PLOT_WIDTH = 500;
/** Below this window width the tall charts are lower. */
export const PHONE_WINDOW_WIDTH = 600;
let gradientCount = 0;
/** Portuguese month labels shared by the approved axes. */
export function monthText(date: string) {
  return ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"][Number(date.slice(5, 7)) - 1] + "/" + date.slice(2, 4);
}
/** Render the approved SVG elements without changing their order. */
export function node<K extends keyof SVGElementTagNameMap>(tag: K, attributes: Record<string, string | number> = {}, textContent?: string) {
  const element = document.createElementNS("http://www.w3.org/2000/svg", tag);
  Object.entries(attributes).forEach(([key, value]) => element.setAttribute(key, String(value)));
  if (textContent !== undefined) element.textContent = textContent;
  return element;
}
/** Turn a described drawing into live elements, keeping its order. */
function svgElement({ tag, attributes, text, children }: Shape): SVGElement {
  const element = node(tag, attributes, text);
  element.append(...children.map(svgElement));
  return element;
}
export function label(x: number, y: number, text: string, settings: LabelSettings = {}) {
  return svgElement(labelShape(x, y, text, settings)) as SVGTextElement;
}
/** Inspect the published values with pointer or keyboard. */
export function chartInspector(plot: HTMLElement, svg: SVGSVGElement, config: Inspector) {
  const cross = node("line", { y1: config.top, y2: config.bottom, stroke: "var(--d-strong)", "stroke-width": 1, visibility: "hidden" });
  svg.append(cross);
  const tip = document.createElement("div");
  tip.className = "tip";
  tip.hidden = true;
  plot.append(tip);
  const positions = Array.from({ length: config.count }, (_, index) => config.x(index));
  let selected = config.count - 1;
  plot.tabIndex = 0;
  plot.setAttribute("role", "group");
  plot.setAttribute("aria-label", config.name + ". Use as setas para consultar os valores.");
  function showAt(index: number) {
    selected = Math.max(0, Math.min(config.count - 1, index));
    cross.setAttribute("x1", String(config.x(selected)));
    cross.setAttribute("x2", String(config.x(selected)));
    cross.setAttribute("visibility", "visible");
    const parts = config.describe(selected);
    tip.replaceChildren(
      ...parts.map((part) => {
        const text = document.createElement(part.strong ? "b" : "span");
        text.textContent = part.text;
        if (part.color) {
          const swatch = document.createElement("i");
          swatch.style.background = part.color;
          text.prepend(swatch);
        }
        return text;
      }),
    );
    tip.hidden = false;
    const ratio = plot.clientWidth / config.width;
    tip.style.left = Math.max(0, Math.min(plot.clientWidth - tip.offsetWidth, config.x(selected) * ratio + 12)) + "px";
    plot.setAttribute("aria-description", parts.map((part) => part.text).join(", "));
  }
  function hide() {
    tip.hidden = true;
    cross.setAttribute("visibility", "hidden");
  }
  svg.addEventListener("pointermove", (event) => {
    const box = svg.getBoundingClientRect();
    const pointerX = ((event.clientX - box.left) / box.width) * config.width;
    if (config.dots) {
      const pointerY = ((event.clientY - box.top) / box.width) * config.width;
      showAt(nearestDotIndex(config.dots, pointerX, pointerY));
      return;
    }
    showAt(nearestPointIndex(positions, pointerX));
  });
  svg.addEventListener("pointerleave", hide);
  plot.onfocus = () => showAt(selected);
  plot.onblur = hide;
  plot.onkeydown = (event) => {
    const moves: Record<string, number> = { ArrowLeft: -1, ArrowRight: 1, Home: -Infinity, End: Infinity };
    if (!(event.key in moves)) return;
    event.preventDefault();
    showAt(selected + moves[event.key]);
  };
}
/** Describe a line chart at one width without touching the page. The server draws its first version from this, and the browser every later one. */
export function lineDrawing(width: number, lines: RenderLine[], options: DrawOptions = {}): LineDrawing | null {
  lines = lines.filter((line) => line.rows.length);
  if (!lines.length) return null;
  const phone = width < PHONE_PLOT_WIDTH;
  const endLabels = !phone && lines.length <= 4;
  const left = options.left || 44;
  const right = width - (endLabels ? 128 : 16);
  const top = options.marks?.length ? 40 : 14;
  const domainStart = options.dateDomain?.[0] ?? lines[0].rows[0][0];
  const domainEnd = options.dateDomain?.[1] ?? lines[0].rows.at(-1)![0];
  lines = lines.map((line) => ({ ...line, rows: clipRowsToDomain(line.rows, domainStart, domainEnd, line.stepped) })).filter((line) => line.rows.length);
  const dates = lines[0].rows.map((row) => row[0]);
  const ticks = dateAxisTicks(options.dateDomain ?? dates, right - left, lines[0].thinnedFrom, options.dateAxis);
  const axisRows = options.dateAxis === "years" ? Math.max(1, Math.ceil(((ticks.length - 1) * 66) / (right - left))) : 1;
  const height = (options.height || 280) + (axisRows - 1) * 16;
  const bottom = height - 28 - (axisRows - 1) * 16;
  const firstTime = Date.parse(options.dateAxis === "years" ? ticks[0].date : domainStart);
  const lastTime = Date.parse(options.dateAxis === "years" ? ticks.at(-1)!.date : domainEnd);
  const numeric = lines.flatMap((line) => line.rows.map((row) => row[1])).filter(Number.isFinite);
  const scale = niceScale(numeric, options);
  const low = scale.minimum;
  const high = scale.maximum + (options.marks?.length ? scale.step : 0);
  if (high > scale.maximum) scale.ticks.push(high);
  const xDate = (date: string) => left + ((Date.parse(date) - firstTime) / (lastTime - firstTime || 1)) * (right - left);
  const x = (index: number) => xDate(dates[index]);
  const y = (value: number) => bottom - ((value - low) / (high - low)) * (bottom - top);
  const svg = shape("svg", { width, height, viewBox: "0 0 " + width + " " + height, role: "img", "aria-label": lines.map((line) => line.name).join(", ") });
  scale.ticks.forEach((value) => {
    svg.children.push(shape("line", { x1: left, x2: right, y1: y(value), y2: y(value), stroke: value === low ? "var(--d-axis)" : "var(--d-grid)" }));
    svg.children.push(labelShape(left - 6, y(value) + 4, options.axis ? options.axis(value, scale.digits, scale.step) : number(value, scale.digits), { anchor: "end" }));
  });
  if (options.baseline !== undefined) svg.children.push(shape("line", { x1: left, x2: right, y1: y(options.baseline), y2: y(options.baseline), stroke: "var(--d-axis)", "stroke-dasharray": "3 3" }));
  drawDateAxis(svg, ticks, { xDate, y, left, right, top, bottom, phone }, axisRows);
  function pathFor(line: RenderLine) {
    return line.rows.map((row, index) => (index === 0 ? "M" : line.stepped ? "H" : "L") + xDate(row[0]) + (index && line.stepped ? "V" : " ") + y(row[1])).join("");
  }
  if (options.band && lines.length > 1) {
    const joined = lines[0].rows.filter((row) => row[0] >= lines[1].rows[0][0] && row[0] <= lines[1].rows.at(-1)![0]);
    const upper = { ...lines[0], rows: joined };
    const reverse = joined
      .slice()
      .reverse()
      .map((row) => "L" + xDate(row[0]) + " " + y(valueAtDate(lines[1].rows, row[0], lines[1].stepped)))
      .join("");
    const gradientId = "band-" + ++gradientCount;
    const defs = shape("defs");
    const gradient = shape("linearGradient", { id: gradientId, x1: 0, y1: 0, x2: 0, y2: 1 });
    gradient.children.push(shape("stop", { offset: "0%", style: "stop-color:var(--d-c1);stop-opacity:.4" }), shape("stop", { offset: "100%", style: "stop-color:var(--d-c1);stop-opacity:.02" }));
    defs.children.push(gradient);
    svg.children.push(defs);
    svg.children.push(shape("path", { d: pathFor(upper) + reverse + "Z", fill: "url(#" + gradientId + ")" }));
  }
  lines
    .slice()
    .reverse()
    .forEach((line) => {
      const focused = !options.focus || options.focus === line.key;
      const color = focused ? line.color : "var(--d-neutral)";
      svg.children.push(shape("path", { d: pathFor(line), fill: "none", stroke: color, "stroke-width": focused ? 2.5 : 1.75, "stroke-linecap": "round", "stroke-linejoin": "round", class: "ln" }));
      const last = line.rows.at(-1)!;
      svg.children.push(shape("circle", { cx: xDate(last[0]), cy: y(last[1]), r: 4, fill: color, stroke: "var(--d-surface)", "stroke-width": 2 }));
    });
  if (endLabels) drawEndLabels(svg, lines, { xDate, y, left, right, top, bottom, phone }, options.endLabelGap);
  drawCycleMarks(svg, options.marks || [], lines[0], { xDate, y, left, right, top, bottom, phone });
  const inspector: Inspector = {
    width,
    top,
    bottom,
    x,
    count: dates.length,
    name: lines.map((line) => line.name).join(", "),
    describe: (index) => {
      const date = dates[index];
      return [
        { text: dateLabel(date), strong: true },
        ...lines.map((line) => {
          const row = line.rows.findLast((row) => row[0] <= date);
          return { text: line.name + ": " + (row ? (line.precise || line.format)(row[1]) : (options.unavailableLabel ?? "sem dado")), color: line.color };
        }),
      ];
    },
  };
  return { svg, left, right, inspector };
}

/** Draw a line chart at the plot's own width and let people inspect its values. */
export function drawLine(plot: HTMLElement, lines: RenderLine[], options: DrawOptions = {}) {
  const drawing = lineDrawing(plot.clientWidth, lines, options);
  if (!drawing) {
    plot.textContent = "Não há valores neste período. Escolha outro período.";
    return;
  }
  const svg = svgElement(drawing.svg) as SVGSVGElement;
  plot.replaceChildren(svg);
  chartInspector(plot, svg, drawing.inspector);
}

/** Set up the approved lines, axes and labels of a series chart. */
export function seriesChartInput(settings: SeriesChartSettings, phoneWindow: boolean): { lines: RenderLine[]; options: DrawOptions } {
  const { lines, history, band, marks, compact, valueScale, valueSuffix, dateAxis, currencyAxis, trimAxisDecimals, dateDomain, endLabelGap, unavailableLabel } = settings;
  const shortNames: Record<string, string> = {
    selic_meta: "Meta Selic",
    ipca_12m: "IPCA 12 meses",
    usd_brl: "Dólar",
    juro_real: "Juro real",
    ibge: "Desemprego",
    focus_selic_fim_ano: "Selic esperada",
  };
  const rendered: RenderLine[] = lines.map((item, index) => ({
    key: item.key,
    name: shortNames[item.key] ?? item.name,
    endLabel: item.endLabel,
    endLabelAtPoint: item.endLabelAtPoint,
    rows: item.points,
    stepped: item.stepped,
    thinnedFrom: item.thinnedFrom,
    color: index === 0 ? "var(--d-c1)" : "var(--d-neutral)",
    format: (value) => (valueScale === 1 ? formatValue(item.unit, value) : `${number(value / valueScale, 2)} ${valueSuffix}`),
    precise: valueScale === 1 ? undefined : (value) => formatValue(item.unit, value),
  }));
  let height = compact ? 150 : 230;
  if (history) height = phoneWindow ? 300 : 380;
  let left = compact && lines[0]?.unit === "brl" ? 60 : 44;
  if (currencyAxis) left = 94;
  const options: DrawOptions = {
    height,
    left,
    dateAxis,
    dateDomain,
    endLabelGap,
    unavailableLabel,
    small: compact,
    zero: lines[0]?.key === "selic_meta",
    band,
    marks,
    axis: (value, digits, step) => {
      if (valueScale !== 1) {
        const scaledDigits = Math.min(axisTickDigits(step / valueScale), axisTickDigits(value / valueScale));
        return `${formatValue(lines[0].unit, value / valueScale, scaledDigits)} ${valueSuffix}`;
      }
      if (currencyAxis || (compact && lines[0]?.unit === "brl")) return "R$ " + number(value, trimAxisDecimals ? axisTickDigits(value) : 2);
      return number(value, digits) + (lines[0]?.unit.startsWith("percent") ? "%" : "");
    },
  };
  return { lines: rendered, options };
}

/** Draw a series chart once the plot has a visible width. */
export function drawSeriesChart(host: HTMLElement, settings: SeriesChartSettings) {
  const { lines, options } = seriesChartInput(settings, window.innerWidth < PHONE_WINDOW_WIDTH);
  drawLine(host, lines, options);
}
