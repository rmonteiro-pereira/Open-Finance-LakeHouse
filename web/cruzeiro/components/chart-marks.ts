import { dateLabel, signedPoints, type Point } from "../domain/numbers";
import { labelShape, shape, textWidth, type Shape } from "./chart-shapes";
import type { ChartAnnotations, ChartDot, DecisionSettings, RangePoint, StepValues, ValueRange } from "./chart-settings";
import type { Inspector, TooltipText } from "./chart-inspector";
import type { Geometry, RenderLine } from "./chart-rendering";

export type Segment = { x1: number; y1: number; x2: number; y2: number };
/** A dot at the place where the chart draws it. */
export type PlacedDot = { dot: ChartDot; line: RenderLine; x: number; y: number };

const DOT_RADIUS = 4.5;
const CHOSEN_DOT_RADIUS = 6;
let gradientCount = 0;

export function hasValue(row: Point): boolean {
  return Number.isFinite(row[1]);
}

/** A line without observations is still drawn when it has dots. */
export function hasContent({ rows, dots }: RenderLine): boolean {
  return rows.some(hasValue) || Boolean(dots?.length);
}

/** Where a line ends: its last observation with a value, or its last dot when it has only dots. */
export function lineEnd({ rows, dots = [] }: RenderLine): Point {
  const lastRow = rows.findLast(hasValue);
  if (lastRow) return lastRow;
  const lastDot = dots.reduce((last, dot) => (dot.date > last.date ? dot : last));
  return [lastDot.date, lastDot.value];
}

/** The automatic dot at the end of a line would cover a dot that the chart placed there. */
export function showsEndDot(line: RenderLine): boolean {
  if (line.hideEndDot) return false;
  const [date] = lineEnd(line);
  return !line.dots?.some((dot) => dot.date === date);
}

/** The dates of a chart, in order: those of the first line with observations, and those of every dot. */
export function chartDates(lines: RenderLine[]): string[] {
  const rowDates = lines.find((line) => line.rows.length)?.rows.map((row) => row[0]) ?? [];
  const dotDates = lines.flatMap(({ dots = [] }) => dots.map((dot) => dot.date));
  return dotDates.length ? [...new Set([...rowDates, ...dotDates])].sort() : rowDates;
}

/** The path of a line. It lifts the pen where a value is missing. */
export function linePath({ rows, stepped }: RenderLine, { xDate, y }: Pick<Geometry, "xDate" | "y">): string {
  let penDown = false;
  return rows
    .map((row) => {
      const starts = !penDown;
      penDown = hasValue(row);
      if (!penDown) return "";
      if (starts) return "M" + xDate(row[0]) + " " + y(row[1]);
      return (stepped ? "H" : "L") + xDate(row[0]) + (stepped ? "V" : " ") + y(row[1]);
    })
    .join("");
}

/** The straight strokes that `linePath` draws. */
export function lineSegments({ rows, stepped }: RenderLine, { xDate, y }: Pick<Geometry, "xDate" | "y">): Segment[] {
  return rows.slice(1).flatMap((row, index) => {
    const previous = rows[index];
    if (!hasValue(previous) || !hasValue(row)) return [];
    const start = { x: xDate(previous[0]), y: y(previous[1]) };
    const end = { x: xDate(row[0]), y: y(row[1]) };
    if (!stepped) return [{ x1: start.x, y1: start.y, x2: end.x, y2: end.y }];
    return [
      { x1: start.x, y1: start.y, x2: end.x, y2: start.y },
      { x1: end.x, y1: start.y, x2: end.x, y2: end.y },
    ];
  });
}

/** The stroke of a line with its own dash, width or corners. Round ends would close the small spaces of a dotted line. */
export function ownStroke({ dash, width, sharp }: Pick<RenderLine, "dash" | "width" | "sharp">): Shape["attributes"] {
  const attributes: Shape["attributes"] = {};
  if (width !== undefined) attributes["stroke-width"] = width;
  if (sharp) {
    attributes["stroke-linecap"] = "butt";
    attributes["stroke-linejoin"] = "miter";
  }
  if (dash) {
    attributes["stroke-dasharray"] = dash;
    attributes["stroke-linecap"] = "butt";
  }
  return attributes;
}

/** Split a range where the lowest or the highest value is missing. */
function rangeRuns(points: RangePoint[]): RangePoint[][] {
  const runs: RangePoint[][] = [[]];
  points.forEach((point) => {
    const [date, low, high] = point;
    if (hasValue([date, low]) && hasValue([date, high])) runs.at(-1)!.push(point);
    else runs.push([]);
  });
  return runs.filter((run) => run.length > 1);
}

/** The corners of one edge, from left to right. A stepped edge keeps its value until the next date. */
function edgeCorners(edge: Point[], { xDate, y }: Geometry, stepped = false): string[] {
  return edge.flatMap(([date, value], index) => {
    const corner = `${xDate(date)} ${y(value)}`;
    return stepped && index > 0 ? [`${xDate(date)} ${y(edge[index - 1][1])}`, corner] : [corner];
  });
}

/** Paint the space from the lowest to the highest value, with a gap where one of them is missing. */
export function drawValueRange(svg: Shape, { points, stepped }: ValueRange, geometry: Geometry) {
  const inside = points.filter(([date]) => geometry.xDate(date) >= geometry.left - 0.5 && geometry.xDate(date) <= geometry.right + 0.5);
  rangeRuns(inside).forEach((run) => {
    const highEdge = run.map(([date, , high]): Point => [date, high]);
    const lowEdge = run.map(([date, low]): Point => [date, low]);
    const outline = [...edgeCorners(highEdge, geometry, stepped), ...edgeCorners(lowEdge, geometry, stepped).reverse()];
    svg.children.push(shape("path", { d: `M${outline.join("L")}Z`, fill: "var(--d-c1)", opacity: 0.1 }));
  });
}

/** Paint the space between zero and the parts of a line that are below it. */
export function drawBelowZero(svg: Shape, line: RenderLine, geometry: Geometry) {
  const zeroY = geometry.y(0);
  const areas = lineSegments(line, geometry)
    .filter(({ y1, y2 }) => y1 > zeroY || y2 > zeroY)
    .map(({ x1, y1, x2, y2 }) => {
      const crossing = x1 + ((x2 - x1) * (zeroY - y1)) / (y2 - y1);
      const start = y1 > zeroY ? x1 : crossing;
      const end = y2 > zeroY ? x2 : crossing;
      return `M${start} ${zeroY}L${start} ${Math.max(zeroY, y1)}L${end} ${Math.max(zeroY, y2)}L${end} ${zeroY}Z`;
    });
  if (areas.length) svg.children.push(shape("path", { d: areas.join(""), fill: "var(--d-c2)", "fill-opacity": 0.24, stroke: "none" }));
}

/** The value of a line at any date: on the way between two observations, or the last one of a stepped line. */
function valueAtDate(rows: Point[], date: string, stepped = false) {
  const previous = rows.findLast((row) => row[0] <= date);
  const following = rows.find((row) => row[0] >= date);
  if (!previous) return following?.[1] ?? 0;
  if (!following || stepped || previous[0] === date) return previous[1];
  const ratio = (Date.parse(date) - Date.parse(previous[0])) / (Date.parse(following[0]) - Date.parse(previous[0]));
  return previous[1] + ratio * (following[1] - previous[1]);
}

/** Fill the space between the first two lines with a gradient. */
export function drawBand(svg: Shape, [first, second]: RenderLine[], geometry: Geometry) {
  const { xDate, y } = geometry;
  const joined = first.rows.filter((row) => row[0] >= second.rows[0][0] && row[0] <= second.rows.at(-1)![0]);
  const reverse = joined
    .slice()
    .reverse()
    .map((row) => "L" + xDate(row[0]) + " " + y(valueAtDate(second.rows, row[0], second.stepped)))
    .join("");
  const gradientId = "band-" + ++gradientCount;
  const defs = shape("defs");
  const gradient = shape("linearGradient", { id: gradientId, x1: 0, y1: 0, x2: 0, y2: 1 });
  gradient.children.push(shape("stop", { offset: "0%", style: "stop-color:var(--d-c1);stop-opacity:.4" }), shape("stop", { offset: "100%", style: "stop-color:var(--d-c1);stop-opacity:.02" }));
  defs.children.push(gradient);
  svg.children.push(defs);
  svg.children.push(shape("path", { d: linePath({ ...first, rows: joined }, geometry) + reverse + "Z", fill: "url(#" + gradientId + ")" }));
}

/** Move positions apart until neighbours keep `spacing`, without passing the last one. */
function spreadPositions(positions: number[], spacing: number): number[] {
  const spread = [...positions];
  for (let index = 1; index < spread.length; index++) spread[index] = Math.max(spread[index], spread[index - 1] + spacing);
  spread[spread.length - 1] = positions.at(-1)!;
  for (let index = spread.length - 2; index >= 0; index--) spread[index] = Math.min(spread[index], spread[index + 1] - spacing);
  return spread;
}

/** The dots of every line, in order of date. */
export function placeDots(lines: RenderLine[], geometry: Geometry, { dotSpacing }: ChartAnnotations): PlacedDot[] {
  return lines.flatMap((line) => {
    const dots = (line.dots ?? []).map((dot) => ({ dot, line, x: geometry.xDate(dot.date), y: geometry.y(dot.value) })).sort((first, second) => first.x - second.x);
    if (!dotSpacing || !dots.length) return dots;
    const positions = spreadPositions(
      dots.map(({ x }) => x),
      dotSpacing,
    );
    return dots.map((placed, index) => ({ ...placed, x: positions[index] }));
  });
}

/** Join each dot to its earlier value. The tick marks the earlier end. */
export function drawStems(svg: Shape, dots: PlacedDot[], { y }: Geometry) {
  dots.forEach(({ dot, x, y: dotY }) => {
    if (dot.earlier === undefined) return;
    const earlierY = y(dot.earlier);
    svg.children.push(shape("line", { x1: x, x2: x, y1: dotY, y2: earlierY, stroke: "var(--d-muted)", "stroke-width": 1 }));
    svg.children.push(shape("line", { x1: x - 4, x2: x + 4, y1: earlierY, y2: earlierY, stroke: "var(--d-strong)", "stroke-width": 2 }));
  });
}

/** The chosen dot is larger, so it stands out without relying on colour. */
export function drawDots(svg: Shape, dots: PlacedDot[], chosenDot?: string) {
  dots.forEach(({ dot, line, x, y }) => {
    const radius = line.dotRadius ?? DOT_RADIUS;
    svg.children.push(
      shape("circle", {
        cx: x,
        cy: y,
        r: dot.key === chosenDot ? CHOSEN_DOT_RADIUS : radius,
        fill: dot.hollow ? "var(--d-surface)" : line.color,
        stroke: line.color,
        "stroke-width": radius < 4 ? 1 : 2,
        "data-dot": dot.key,
      }),
    );
  });
}

/** A dashed vertical line at one day. Its text moves sideways when it would leave the drawing. */
export function drawDayMark(svg: Shape, { date, text }: { date: string; text: string }, width: number, { xDate, left, right, top, bottom }: Geometry) {
  const x = xDate(date);
  if (x < left || x > right) return;
  const size = 10;
  const halfText = textWidth(text, size) / 2;
  const textX = Math.max(halfText + 2, Math.min(width - halfText - 2, x));
  svg.children.push(shape("line", { x1: x, x2: x, y1: top, y2: bottom, stroke: "var(--d-neutral)", "stroke-dasharray": "3 4" }));
  svg.children.push(labelShape(textX, top - 12, text, { anchor: "middle", size }));
}

/** One step of a stepped line: a value and the dates between which it holds. */
export type Step = { start: string; end: string; value: number };

/** The steps of a line. The last observation only closes the last step. */
export function lineSteps({ rows }: RenderLine): Step[] {
  return rows.slice(1).flatMap(([end], index) => {
    const [start, value] = rows[index];
    return Number.isFinite(value) ? [{ start, end, value }] : [];
  });
}

const STEP_VALUE_SIZE = 10.5;

/** Write the value of each step in the middle of it. A value without room, or that another line would cross, is left to the tooltip. */
export function drawStepValues(svg: Shape, lines: RenderLine[], settings: StepValues, geometry: Geometry) {
  const stepped = lines.find((line) => line.key === settings.line);
  if (!stepped) return;
  const { xDate, y, bottom } = geometry;
  const reference = lines.find((line) => line.key === settings.reference);
  const levels = lines
    .filter((line) => line !== stepped && !line.hideStroke)
    .flatMap((line) => lineSegments(line, geometry))
    .filter(({ y1, y2 }) => y1 === y2);
  lineSteps(stepped).forEach(({ start, end, value }) => {
    const text = stepped.format(value);
    const width = text.length * 6.4;
    if (xDate(end) - xDate(start) < width + 8) return;
    const middle = (xDate(start) + xDate(end)) / 2;
    const isUnder = reference !== undefined && value < valueAtDate(reference.rows, start, reference.stepped);
    const baseline = y(value) + (isUnder ? 19 : -9);
    if (baseline < 23 || baseline > bottom - 7) return;
    const isCrossed = levels.some(({ x1, x2, y1 }) => x2 > middle - width / 2 && x1 < middle + width / 2 && y1 >= baseline - 14 && y1 <= baseline + 6);
    if (isCrossed) return;
    svg.children.push(labelShape(middle, baseline, text, { anchor: "middle", size: STEP_VALUE_SIZE, strong: true, halo: true }));
  });
}

/** Below this distance between two decisions their changes would touch, so each shows only its sign. */
const DECISION_NUMBER_SPACE = 38;

function decisionSign(change: number): string {
  if (change === 0) return "–";
  return change > 0 ? "▲" : "▼";
}

/** Mark each decision under the plot, with its change in basis points where all of them fit. */
export function drawDecisions(svg: Shape, { marks, below }: DecisionSettings, { xDate, left, right, bottom }: Geometry) {
  const placed = marks.map(({ date, change }) => ({ change, x: xDate(date) })).filter(({ x }) => x >= left - 0.5 && x <= right + 0.5);
  const signsOnly = placed.some(({ x }, index) => index > 0 && x - placed[index - 1].x < DECISION_NUMBER_SPACE);
  const top = bottom + below;
  svg.attributes["data-decision-text"] = signsOnly ? "signs" : "numbers";
  placed.forEach(({ change, x }) => {
    svg.children.push(shape("line", { x1: x, x2: x, y1: top, y2: top + 6, stroke: "var(--d-neutral)" }));
    const text = signsOnly ? decisionSign(change) : signedPoints(change);
    svg.children.push(labelShape(x, top + 20, text, { anchor: "middle", size: signsOnly ? 8 : 10, strong: true, halo: true }));
  });
}

/** The tooltip stops at each dot. Dots of several lines at one date share a stop. */
export function dotReadout(dots: PlacedDot[]): Pick<Inspector, "x" | "count" | "describe"> {
  const stops = [...new Set(dots.map((dot) => dot.x))].sort((first, second) => first - second);
  return {
    x: (index) => stops[index],
    count: stops.length,
    describe: (index) => {
      const here = dots.filter((dot) => dot.x === stops[index]);
      const [{ dot, line }] = here;
      return [{ text: line.hideStroke ? dot.name : dateLabel(dot.date), strong: true }, ...here.flatMap(describeDot)];
    },
  };
}

/**
 * One dot in words, for people who hear the chart: the texts of the tooltip, with the name, date and value first when the
 * page left them out, and the earlier value that the stem shows only as a drawing.
 */
export function dotDescription(placed: PlacedDot): string {
  const { dot, line } = placed;
  const format = line.precise ?? line.format;
  const texts = describeDot(placed).map(({ text }) => text);
  const isUnsaid = (fact: string) => !texts.some((text) => text.includes(fact));
  const facts = [dot.name, dateLabel(dot.date), format(dot.value)].filter(isUnsaid);
  const earlier = dot.earlier !== undefined && isUnsaid(format(dot.earlier)) ? [`Antes: ${format(dot.earlier)}`] : [];
  return [...facts, ...texts, ...earlier].join(", ");
}

/** The first text of a dot carries the sample of its line. */
function describeDot({ dot, line }: PlacedDot): TooltipText[] {
  const format = line.precise ?? line.format;
  const texts = dot.details ?? [`${line.hideStroke ? dateLabel(dot.date) : dot.name}: ${format(dot.value)}`];
  return texts.map((text, index) => (index ? { text } : { text, color: line.color, dash: line.dash }));
}
