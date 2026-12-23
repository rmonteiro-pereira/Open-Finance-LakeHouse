import type { Point } from "../domain/numbers";
import { axisTickDigits, formatValue, number, dateLabel, withMinusSign } from "../domain/numbers";
import {
  lineColor,
  windowMeasures,
  type ChartAnnotations,
  type ChartInteractions,
  type ChartMargins,
  type ChartMeasures,
  type CycleMark,
  type LineLook,
  type SeriesChartSettings,
  type ValueRange,
} from "./chart-settings";
import { nearestDotIndex, nearestPointIndex, type ThinnedFrom } from "../domain/chart-line";
import { labelShape, shape, type LabelSettings, type Shape } from "./chart-shapes";
import { chartScale, horizontalAxis, drawValueAxis, clipRowsToDomain, drawEndLabels, drawCycleMarks, type DateAxis, type NamedPosition } from "./chart-axes";
import {
  chartDates,
  drawBand,
  drawBelowZero,
  drawDayMark,
  drawDecisions,
  drawDots,
  drawStems,
  drawStepValues,
  drawValueRange,
  hasContent,
  hasValue,
  lineEnd,
  linePath,
  ownStroke,
  placeDots,
  showsEndDot,
  type PlacedDot,
} from "./chart-marks";
import { chartReadout } from "./chart-readouts";
import { makePositionsChoosable, placeOnPositions } from "./chart-positions";
import { markerFollower, type SharedMarker } from "./chart-shared-marker";
import { focusedDot, makeDotsChoosable } from "./chart-dot-choice";
import { drawPlacedEndLabels, endLabelRoom, endLabelTexts, type EndLabel } from "./chart-end-labels";

/** One line in the approved SVG renderer. */
export type RenderLine = Omit<LineLook, "color"> & {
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
  annotations?: ChartAnnotations;
  /** The spaces besides `left`, already chosen for the phone or the wide window. */
  margins?: Omit<ChartMargins, "left">;
  /** Already chosen for the phone or the wide window. The height and the margins have options of their own. */
  measures?: Omit<ChartMeasures, "height" | "margins">;
};
export type TooltipText = { text: string; strong?: boolean; color?: string; dash?: string };
export type Inspector = {
  width: number;
  top: number;
  bottom: number;
  x: (index: number) => number;
  count: number;
  /** Where each value sits, when the chart is a scatter of dots instead of values in order from left to right. */
  dots?: { x: number; y: number }[];
  name: string;
  describe: (index: number) => TooltipText[];
  /** The date of each value, when the chart is read along its dates. */
  dates?: string[];
};
/** A described line chart, the left and right ends of its axes, its dots, the named places of its axis, and what its tooltip needs. */
export type LineDrawing = { svg: Shape; left: number; right: number; dots: PlacedDot[]; positions?: NamedPosition[]; inspector: Inspector };
/** Below this plot width the chart drops the names at the end of its lines. */
export const PHONE_PLOT_WIDTH = 500;
/** Below this window width the tall charts are lower. */
export const PHONE_WINDOW_WIDTH = 600;
/** The room that the default names need right of the plot. */
const DEFAULT_NAMES_WIDTH = 128;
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
export function svgElement({ tag, attributes, text, children }: Shape): SVGElement {
  const element = node(tag, attributes, text);
  element.append(...children.map(svgElement));
  return element;
}
export function label(x: number, y: number, text: string, settings: LabelSettings = {}) {
  return svgElement(labelShape(x, y, text, settings)) as SVGTextElement;
}
/** A dashed line shows its pattern in the tooltip, so that two lines can be told apart without their colours. */
function tooltipSwatch(color: string, dash?: string): Element {
  if (dash) {
    const sample = node("svg", { width: 22, height: 10, "aria-hidden": "true", style: "flex:none" });
    sample.append(node("line", { x1: 0, x2: 22, y1: 5, y2: 5, stroke: color, "stroke-width": 2, "stroke-dasharray": dash }));
    return sample;
  }
  const swatch = document.createElement("i");
  swatch.style.background = color;
  return swatch;
}
/** Inspect the published values with pointer or keyboard. The result lets other controls of the chart show the values too. `onShow` receives the value shown, or null when it is hidden. */
export function chartInspector(plot: HTMLElement, svg: SVGSVGElement, config: Inspector, onShow: (index: number | null) => void = () => {}) {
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
        if (part.color) text.prepend(tooltipSwatch(part.color, part.dash));
        return text;
      }),
    );
    tip.hidden = false;
    const ratio = plot.clientWidth / config.width;
    tip.style.left = Math.max(0, Math.min(plot.clientWidth - tip.offsetWidth, config.x(selected) * ratio + 12)) + "px";
    plot.setAttribute("aria-description", parts.map((part) => part.text).join(", "));
    onShow(selected);
  }
  function hide() {
    tip.hidden = true;
    cross.setAttribute("visibility", "hidden");
    onShow(null);
  }
  function drawingX(clientX: number): number {
    const box = svg.getBoundingClientRect();
    return ((clientX - box.left) / box.width) * config.width;
  }
  svg.addEventListener("pointermove", (event) => {
    const box = svg.getBoundingClientRect();
    const pointerX = drawingX(event.clientX);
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
  return {
    showAt: (x: number) => showAt(nearestPointIndex(positions, x)),
    hide,
    stopAt: (clientX: number) => nearestPointIndex(positions, drawingX(clientX)),
    selectedStop: () => selected,
  };
}
/** Room above the plot for the texts that stand there. */
function topSpace({ marks, annotations }: DrawOptions): number {
  if (marks?.length) return 40;
  return annotations?.dayMark ? 30 : 14;
}

/** Every value the scale has to reach. */
function drawnValues({ rows, dots = [] }: RenderLine): number[] {
  return [...rows.map((row) => row[1]), ...dots.flatMap((dot) => [dot.value, dot.earlier ?? dot.value])];
}

/** The scale reaches the range too, where the plot shows it. */
function rangeValues(valueRange: ValueRange | undefined, [first, last]: [string, string]): number[] {
  return (valueRange?.points ?? []).filter(([date]) => date >= first && date <= last).flatMap(([, low, high]) => [low, high]);
}

/** The part of a line inside the date range. A clipped line gets a value at the edge, and a dot outside is left out. */
function lineInRange(line: RenderLine, start: string, end: string): RenderLine {
  const dots = line.dots?.filter(({ date }) => date >= start && date <= end);
  return { ...line, rows: clipRowsToDomain(line.rows, start, end, line.stepped), dots };
}

type LineWithDots = { line: RenderLine; dots: PlacedDot[]; color: string; strokeWidth: number; chosenDot?: string };

/** One line over its own dots, and the automatic dot at its end. */
function drawLineWithDots(svg: Shape, geometry: Geometry, { line, dots, color, strokeWidth, chosenDot }: LineWithDots) {
  drawDots(svg, dots, chosenDot);
  if (!line.hideStroke && line.rows.length) {
    const attributes: Shape["attributes"] = {
      d: linePath(line, geometry),
      fill: "none",
      stroke: color,
      "stroke-width": strokeWidth,
      "stroke-linecap": "round",
      "stroke-linejoin": "round",
      class: "ln",
      ...ownStroke(line),
    };
    // The line runs over its dots, and must not take their clicks.
    if (dots.length) attributes["pointer-events"] = "none";
    svg.children.push(shape("path", attributes));
  }
  if (!showsEndDot(line)) return;
  const [date, value] = lineEnd(line);
  svg.children.push(shape("circle", { cx: geometry.xDate(date), cy: geometry.y(value), r: 4, fill: color, stroke: "var(--d-surface)", "stroke-width": 2 }));
}

/** What a drawing is made of, once every position is known. */
export type DrawnParts = { lines: RenderLine[]; dots: PlacedDot[]; frame: Geometry & { width: number; height: number }; options: DrawOptions };

/** Every line, each over its own dots. */
function drawLines(svg: Shape, { lines, dots, frame, options: { focus, annotations, measures } }: DrawnParts) {
  const inPaintOrder = measures?.lastLineOnTop ? lines : lines.slice().reverse();
  inPaintOrder.forEach((line) => {
    const focused = !focus || focus === line.key;
    const color = focused ? line.color : "var(--d-neutral)";
    const lineDots = dots.filter((dot) => dot.line === line);
    drawLineWithDots(svg, frame, { line, dots: lineDots, color, strokeWidth: focused ? 2.5 : 1.75, chosenDot: annotations?.chosenDot });
  });
}

function drawMarksUnderLines(svg: Shape, { lines, dots, frame, options }: DrawnParts) {
  const { valueRange, shadeBelowZero, dayMark } = options.annotations ?? {};
  if (valueRange) drawValueRange(svg, valueRange, frame);
  if (shadeBelowZero) drawBelowZero(svg, lines[0], frame);
  if (dayMark && !dayMark.overLines) drawDayMark(svg, dayMark, frame.width, frame);
  drawStems(svg, dots, frame);
  if (options.band && lines.length > 1) drawBand(svg, lines, frame);
}

/** A chart that chose a placement for its names has `placedLabels`. The others have the default names where they fit. */
type EndNames = { placedLabels: EndLabel[]; defaultEndLabels: boolean };

function drawMarksOverLines(svg: Shape, { lines, dots, frame, options }: DrawnParts, { placedLabels, defaultEndLabels }: EndNames) {
  const { dayMark, endLabels, decisions, stepValues } = options.annotations ?? {};
  if (dayMark?.overLines) drawDayMark(svg, dayMark, frame.width, frame);
  if (defaultEndLabels) drawEndLabels(svg, lines, frame, options.endLabelGap);
  if (endLabels) drawPlacedEndLabels(svg, frame, { settings: endLabels, labels: placedLabels, lines, dots });
  const markedLine = lines.find((line) => line.rows.length);
  if (markedLine) drawCycleMarks(svg, options.marks || [], markedLine, frame);
  if (decisions) drawDecisions(svg, decisions, frame);
  if (stepValues) drawStepValues(svg, lines, stepValues, frame);
}

/** Describe a line chart at one width without touching the page. The server draws its first version from this, and the browser every later one. */
export function lineDrawing(width: number, lines: RenderLine[], options: DrawOptions = {}): LineDrawing | null {
  lines = lines.filter(hasContent);
  if (!lines.length) return null;
  const phone = width < PHONE_PLOT_WIDTH;
  const { annotations = {}, measures = {}, margins = {} } = options;
  const defaultEndLabels = !annotations.endLabels && !phone && lines.length <= 4;
  const left = options.left || 44;
  const top = margins.top ?? topSpace(options);
  const wholeRange = chartDates(lines);
  const range: [string, string] = options.dateDomain ?? [wholeRange[0], wholeRange.at(-1)!];
  lines = lines.map((line) => lineInRange(line, ...range)).filter(hasContent);
  if (!lines.length) return null;
  const placedLabels = annotations.endLabels && endLabelTexts(lines, annotations, width - left, margins.right);
  const plainRight = defaultEndLabels ? Math.max(DEFAULT_NAMES_WIDTH, margins.right ?? 0) : (margins.right ?? 16);
  const right = width - (placedLabels?.gutter ?? plainRight);
  const dates = chartDates(lines);
  const dateAxis = horizontalAxis(options.dateAxis, { dates, range, tickDates: options.dateDomain, thinnedFrom: lines[0].thinnedFrom }, { left, right });
  const bottomSpace = (margins.bottom ?? 28) + dateAxis.extraHeight;
  const labelledHeight = placedLabels ? top + endLabelRoom(placedLabels.labels) + bottomSpace : 0;
  const height = Math.max((options.height || 280) + dateAxis.extraHeight, labelledHeight);
  const bottom = height - bottomSpace;
  const numeric = [...lines.flatMap(drawnValues), ...rangeValues(annotations.valueRange, range)].filter(Number.isFinite);
  const scale = chartScale(numeric, measures, annotations.shadeBelowZero ? { ...options, baseline: options.baseline ?? 0 } : options);
  const low = scale.minimum;
  const high = scale.maximum + (options.marks?.length ? scale.step : 0);
  if (high > scale.maximum) scale.ticks.push(high);
  const y = (value: number) => bottom - ((value - low) / (high - low || 1)) * (bottom - top);
  const name = lines.map((line) => line.name).join(", ");
  const svg = shape("svg", { width, height, viewBox: "0 0 " + width + " " + height, role: "img", "aria-label": name });
  const frame = { xDate: dateAxis.xDate, y, left, right, top, bottom, phone, width, height };
  drawValueAxis(svg, { scale, measures, format: options.axis ?? number, baseline: options.baseline, strongZero: annotations.shadeBelowZero }, frame);
  dateAxis.draw(svg, bottom);
  const dots = placeDots(lines, frame, annotations);
  const parts: DrawnParts = { lines, dots, frame, options };
  drawMarksUnderLines(svg, parts);
  drawLines(svg, parts);
  drawMarksOverLines(svg, parts, { placedLabels: placedLabels?.labels ?? [], defaultEndLabels });
  const { positions } = dateAxis;
  const stops = positions ?? dates.map((date) => ({ date, name: dateLabel(date) }));
  return { svg, left, right, dots, positions, inspector: { width, top: measures.pointerTop ?? top, bottom, name, ...chartReadout(parts, stops) } };
}

/** Mark the date that people read in the other charts of the group. */
function followOtherCharts(plot: HTMLElement, svg: SVGSVGElement, { top, bottom, dates, x }: Inspector, sharedMarker: SharedMarker): (() => void) | undefined {
  if (!dates) return undefined;
  const marker = node("line", { y1: top, y2: bottom, stroke: "var(--d-strong)", "stroke-width": 1, visibility: "hidden" });
  svg.append(marker);
  return sharedMarker.follow(plot, markerFollower(marker, dates, x));
}

/** Draw a line chart at the plot's own width and let people inspect its values. The interactions let them also choose a dot or a place on the axis, and link it to other charts. The result, when there is one, ends that link. */
export function drawLine(plot: HTMLElement, lines: RenderLine[], options: DrawOptions = {}, interactions: ChartInteractions = {}): (() => void) | undefined {
  const { onChooseDot, onChoosePosition, sharedMarker } = interactions;
  const drawing = lineDrawing(plot.clientWidth, lines, options);
  if (!drawing) {
    plot.textContent = "Não há valores neste período. Escolha outro período.";
    return undefined;
  }
  const focusedKey = onChooseDot ? focusedDot(plot) : null;
  const svg = svgElement(drawing.svg) as SVGSVGElement;
  plot.replaceChildren(svg);
  const { showAt, hide, stopAt, selectedStop } = chartInspector(plot, svg, drawing.inspector, (index) => {
    const { dates } = drawing.inspector;
    if (dates) sharedMarker?.show(plot, index === null ? null : dates[index]);
  });
  const { name, width } = drawing.inspector;
  if (onChoosePosition && drawing.positions) {
    makePositionsChoosable(plot, svg, { chartName: name, keys: drawing.positions.map(({ key }) => key), stopAt, selectedStop, onChoosePosition });
  }
  if (onChooseDot) makeDotsChoosable(plot, svg, { chartName: name, width, dots: drawing.dots, chosenDot: options.annotations?.chosenDot, onChooseDot, showAt, hide }, focusedKey);
  return sharedMarker && followOtherCharts(plot, svg, drawing.inspector, sharedMarker);
}

/** A phone window can need more space between the names of an axis. */
function windowAxis(axis: DateAxis, phoneWindow: boolean): DateAxis {
  if (typeof axis === "string" || !phoneWindow) return axis;
  return { ...axis, spacing: axis.phoneSpacing ?? axis.spacing };
}

/** Set up the approved lines, axes and labels of a series chart. */
export function seriesChartInput(settings: SeriesChartSettings, phoneWindow: boolean): { lines: RenderLine[]; options: DrawOptions } {
  const { lines, dateDomain, annotations } = placeOnPositions(settings);
  const { band, marks, compact, valueScale, valueSuffix, dateAxis, currencyAxis, trimAxisDecimals, endLabelGap, unavailableLabel, minusSign } = settings;
  const { height, margins: { left: ownLeft, ...margins } = {}, ...measures } = windowMeasures(settings, phoneWindow);
  const signed = (text: string) => (minusSign ? withMinusSign(text) : text);
  const shortNames: Record<string, string> = {
    selic_meta: "Meta Selic",
    ipca_12m: "IPCA 12 meses",
    usd_brl: "Dólar",
    juro_real: "Juro real",
    ibge: "Desemprego",
    focus_selic_fim_ano: "Selic esperada",
  };
  const rendered: RenderLine[] = lines.map((item, index) => ({
    dash: item.dash,
    width: item.width,
    hideStroke: item.hideStroke,
    hideEndDot: item.hideEndDot,
    dots: item.dots,
    dotRadius: item.dotRadius,
    sharp: item.sharp,
    hideInTooltip: item.hideInTooltip,
    key: item.key,
    name: shortNames[item.key] ?? item.name,
    endLabel: item.endLabel,
    endLabelAtPoint: item.endLabelAtPoint,
    rows: item.points,
    stepped: item.stepped,
    thinnedFrom: item.thinnedFrom,
    color: lineColor(item, index),
    format: (value) => signed(valueScale === 1 ? formatValue(item.unit, value, item.valueDigits) : `${number(value / valueScale, 2)} ${valueSuffix}`),
    precise: valueScale === 1 ? undefined : (value) => signed(formatValue(item.unit, value, item.valueDigits)),
  }));
  let left = compact && lines[0]?.unit === "brl" ? 60 : 44;
  if (currencyAxis) left = 94;
  function tickText(value: number, digits: number, step: number): string {
    if (valueScale !== 1) {
      const scaledDigits = Math.min(axisTickDigits(step / valueScale), axisTickDigits(value / valueScale));
      return `${formatValue(lines[0].unit, value / valueScale, scaledDigits)} ${valueSuffix}`;
    }
    if (currencyAxis || (compact && lines[0]?.unit === "brl")) return "R$ " + number(value, trimAxisDecimals ? axisTickDigits(value) : 2);
    return number(value, digits) + (lines[0]?.unit.startsWith("percent") ? "%" : "");
  }
  const options: DrawOptions = {
    height,
    left: ownLeft ?? left,
    dateAxis: windowAxis(dateAxis, phoneWindow),
    dateDomain,
    endLabelGap,
    unavailableLabel,
    annotations,
    margins,
    measures,
    small: compact,
    zero: lines[0]?.key === "selic_meta",
    band,
    marks,
    axis: (value, digits, step) => signed(tickText(value, digits, step)),
  };
  return { lines: rendered, options };
}

/** Draw a series chart once the plot has a visible width. The result, when there is one, ends its link to other charts. */
export function drawSeriesChart(host: HTMLElement, settings: SeriesChartSettings, interactions: ChartInteractions = {}): (() => void) | undefined {
  const { lines, options } = seriesChartInput(settings, window.innerWidth < PHONE_WINDOW_WIDTH);
  return drawLine(host, lines, options, interactions);
}
