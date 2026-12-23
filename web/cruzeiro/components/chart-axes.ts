import type { Point } from "../domain/numbers";
import type { ChartMeasures, CycleMark, NamedPositions, SiteColor, SpacedDates } from "./chart-settings";
import { axisTickIndexes, DATE_LABEL_SPACING_PX, type ThinnedFrom } from "../domain/chart-line";
import { positionDay } from "./chart-positions";
import { labelShape, shape, type Shape } from "./chart-shapes";
import { monthText, type RenderLine, type Geometry } from "./chart-rendering";
import { axisTickDigits, number } from "../domain/numbers";
import { lineEnd, showsEndDot } from "./chart-marks";

type CalendarAxis = "observations" | "calendar" | "years";
/** What the horizontal axis names. */
export type DateAxis = CalendarAxis | SpacedDates | NamedPositions;
type DateTick = { date: string; text: string };
const END_LABEL_LINE_HEIGHT = 18;

type ScaleOptions = { baseline?: number; zero?: boolean; small?: boolean; nonnegative?: boolean; tickStep?: number };
function percent(value: number) {
  return number(value) + "%";
}
/** Approved chart geometry and axis placement. */
export function niceScale(values: number[], options: ScaleOptions = {}) {
  let low = Math.min(...values, options.baseline ?? Infinity);
  let high = Math.max(...values, options.baseline ?? -Infinity);
  if (options.zero) low = Math.min(0, low);
  const span = high - low || Math.abs(high) || 1;
  const padding = options.zero ? 0 : span * 0.08;
  high += padding;
  if (high === low) high = low + span;
  if (options.nonnegative) low = Math.max(0, low);
  const rough = (high - low) / (options.small ? 2 : 4);
  const magnitude = 10 ** Math.floor(Math.log10(rough));
  const factor = [1, 2, 2.5, 4, 5, 10].reduce((best, candidate) => (Math.abs(candidate * magnitude - rough) < Math.abs(best * magnitude - rough) ? candidate : best));
  let step = options.tickStep || factor * magnitude;
  let minimum = Math.floor(low / step) * step;
  let maximum = Math.ceil(high / step) * step;
  if (options.small) {
    minimum = Math.floor(low / (step / 2)) * (step / 2);
    while (minimum + 2 * step < high) step *= 2;
    maximum = minimum + 2 * step;
  }
  const ticks = [];
  for (let value = minimum; value <= maximum + step / 100; value += step) ticks.push(Number(value.toPrecision(12)));
  return { minimum, maximum, ticks, step, digits: Math.max(0, -Math.floor(Math.log10(step)) + (factor === 2.5 ? 1 : 0)) };
}
/** The steps of a value axis and the decimal places of its numbers. */
export type AxisScale = ReturnType<typeof niceScale>;

/** About five steps, from the last one at or below the lowest value to the first one at or above the highest. */
function snugScale(values: number[]): AxisScale {
  const low = Math.min(...values);
  const high = Math.max(...values);
  const rough = (high - low || 1) / 5;
  const magnitude = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 2.5, 5, 10].map((factor) => factor * magnitude).find((candidate) => candidate >= rough)!;
  // Division leaves a tiny error, which must not add a step beyond a value that is exactly on one.
  const tolerance = 1e-9;
  const firstStep = Math.floor(low / step + tolerance);
  // Values that are all on one step still need a second one, or the axis would have no height.
  const lastStep = Math.max(firstStep + 1, Math.ceil(high / step - tolerance));
  const ticks = Array.from({ length: lastStep - firstStep + 1 }, (_, index) => Number(((firstStep + index) * step).toPrecision(12)));
  return { minimum: ticks[0], maximum: ticks.at(-1)!, ticks, step, digits: axisTickDigits(step) };
}

/** Steps of half a point, or of one point when the values are more than four points apart. It leaves room above and below the values. */
function halfPointScale(values: number[]): AxisScale {
  const room = 0.2;
  const low = Math.floor((Math.min(...values) - room) * 2) / 2;
  const high = Math.ceil((Math.max(...values) + room) * 2) / 2;
  const step = high - low > 4 ? 1 : 0.5;
  const minimum = Math.floor(low / step) * step;
  const maximum = Math.ceil(high / step) * step;
  const ticks: number[] = [];
  for (let tick = minimum; tick <= maximum; tick += step) ticks.push(tick);
  return { minimum, maximum, ticks, step, digits: step === 1 ? 0 : 1 };
}

/** The scale a chart asks for. Every chart has the padded one unless its measures name another. */
export function chartScale(values: number[], { scale, scaleValues = [] }: Pick<ChartMeasures, "scale" | "scaleValues">, options: ScaleOptions): AxisScale {
  const reached = [...values, ...scaleValues];
  if (!scale) return niceScale(reached, options);
  if (options.baseline !== undefined) reached.push(options.baseline);
  return scale === "snug" ? snugScale(reached) : halfPointScale(reached);
}

type ValueAxis = { scale: AxisScale; measures: Pick<ChartMeasures, "gridColor" | "valueText">; format: (value: number, digits: number, step: number) => string; baseline?: number; strongZero?: boolean };

function gridlineLook(value: number, { scale, measures, strongZero }: ValueAxis): { stroke: SiteColor; "stroke-width"?: number } {
  if (strongZero && value === 0) return { stroke: "var(--d-strong)", "stroke-width": 1.5 };
  if (measures.gridColor) return { stroke: measures.gridColor };
  return { stroke: value === scale.minimum ? "var(--d-axis)" : "var(--d-grid)" };
}

/** The gridlines with their numbers, and the dashed line at the value a chart compares with. */
export function drawValueAxis(svg: Shape, axis: ValueAxis, { left, right, y }: Geometry) {
  const { scale, measures, format, baseline } = axis;
  const { size, gap } = measures.valueText ?? { size: 11, gap: 6 };
  scale.ticks.forEach((value) => {
    svg.children.push(shape("line", { x1: left, x2: right, y1: y(value), y2: y(value), ...gridlineLook(value, axis) }));
    svg.children.push(labelShape(left - gap, y(value) + 4, format(value, scale.digits, scale.step), { anchor: "end", size }));
  });
  if (baseline !== undefined) svg.children.push(shape("line", { x1: left, x2: right, y1: y(baseline), y2: y(baseline), stroke: "var(--d-axis)", "stroke-dasharray": "3 3" }));
}

/** Approved chart geometry and axis placement. */
export function dateTickIndexes(dates: string[], width: number, thinnedFrom?: ThinnedFrom) {
  if (!thinnedFrom || thinnedFrom.positions.length !== dates.length) return axisTickIndexes(dates.length, width);
  // The labels are placed as on the full line, then moved to the kept point that sat at each position.
  const indexes = axisTickIndexes(thinnedFrom.count, width).map((position) => thinnedFrom.positions.indexOf(position));
  return indexes.includes(-1) ? axisTickIndexes(dates.length, width) : indexes;
}

/** Month starts follow elapsed time and retain the series chart's minimum label spacing. */
function calendarDateTicks(dates: string[], width: number): DateTick[] {
  const first = Date.parse(dates[0]);
  const last = Date.parse(dates.at(-1)!);
  const cursor = new Date(dates[0]);
  cursor.setUTCDate(1);
  if (cursor.getTime() < first) cursor.setUTCMonth(cursor.getUTCMonth() + 1);
  const ticks: DateTick[] = [];
  let previousX = -Infinity;
  while (cursor.getTime() <= last) {
    const position = ((cursor.getTime() - first) / (last - first || 1)) * width;
    if (position - previousX >= DATE_LABEL_SPACING_PX) {
      const date = cursor.toISOString().slice(0, 10);
      ticks.push({ date, text: monthText(date) });
      previousX = position;
    }
    cursor.setUTCMonth(cursor.getUTCMonth() + 1);
  }
  return ticks;
}

/** Observation axes keep their approved labels; daily histories use calendar months. */
export function dateAxisTicks(dates: string[], width: number, thinnedFrom?: ThinnedFrom, mode: CalendarAxis = "observations"): DateTick[] {
  if (!dates.length) return [];
  if (mode === "years") return annualDateTicks(dates);
  if (mode === "calendar") return calendarDateTicks(dates, width);

  return dateTickIndexes(dates, width, thinnedFrom).flatMap((index) => {
    const date = dates[index];
    const text = monthText(date);
    return [{ date, text }];
  });
}

/** Calendar years are ticks, not synthetic quotes, including years with no maturity. */
function annualDateTicks(dates: string[]): DateTick[] {
  const firstYear = Number(dates[0].slice(0, 4));
  const lastDate = dates.at(-1)!;
  let lastYear = Number(lastDate.slice(0, 4));
  if (!lastDate.endsWith("-01-01")) lastYear++;
  return Array.from({ length: lastYear - firstYear + 1 }, (_, index) => {
    const date = `${firstYear + index}-01-01`;
    return { date, text: monthText(date) };
  });
}

/** Where a date is, and the lower edge of the plot. */
type DateGeometry = Pick<Geometry, "xDate" | "bottom">;

/** Stagger dense annual labels instead of hiding years or clipping their text. */
function drawDateAxis(svg: Shape, ticks: DateTick[], geometry: DateGeometry, rows: number) {
  ticks.forEach((tick, index) => {
    let anchor = "middle";
    if (index === 0) anchor = "start";
    else if (index === ticks.length - 1) anchor = "end";
    const labelY = geometry.bottom + 22 + (index % rows) * 16;
    svg.children.push(labelShape(geometry.xDate(tick.date), labelY, tick.text, { anchor }));
  });
}

function isNewMonth(date: string, index: number, dates: string[]): boolean {
  return index === 0 || date.slice(0, 7) !== dates[index - 1].slice(0, 7);
}

/** Write as many of the names as fit, from the first one on, each centred under its place in the plot. */
function drawSpacedNames(svg: Shape, ticks: DateTick[], { size, below, spacing, endSpace }: SpacedDates | NamedPositions, { xDate, right, bottom }: DateGeometry & { right: number }) {
  let previousX = -Infinity;
  ticks.forEach(({ date, text }) => {
    const x = xDate(date);
    if (x - previousX < spacing) return;
    previousX = x;
    const nearEnd = endSpace !== undefined && x > right - endSpace;
    svg.children.push(labelShape(x, bottom + below, text, { anchor: nearEnd ? "end" : "middle", size }));
  });
}

/** A named place, and the day that stands for it in the drawing. */
export type NamedPosition = { key: string; name: string; date: string };

/** Everything a chart needs to know about its horizontal axis. */
export type HorizontalAxis = {
  xDate: Geometry["xDate"];
  /** Height for further rows of dates, besides the one that every axis has. */
  extraHeight: number;
  /** The places that an axis without dates names, in order. */
  positions?: NamedPosition[];
  /** Write the dates under a plot that ends at `bottom`. */
  draw: (svg: Shape, bottom: number) => void;
};
type DateRange = [first: string, last: string];
type AxisDates = {
  /** Every date with a value. */
  dates: string[];
  /** The first and the last date of the plot. */
  range: DateRange;
  /** The dates a calendar axis chooses from, when they are not those with a value. */
  tickDates?: string[];
  thinnedFrom?: ThinnedFrom;
};
/** The left and the right side of the plot. */
type Sides = Pick<Geometry, "left" | "right">;

/** Where each date is between the two sides of the plot. */
export function datePosition([first, last]: DateRange, { left, right }: Sides): Geometry["xDate"] {
  const firstTime = Date.parse(first);
  const lastTime = Date.parse(last);
  return (date) => left + ((Date.parse(date) - firstTime) / (lastTime - firstTime || 1)) * (right - left);
}

function calendarAxis(mode: CalendarAxis, { dates, range, tickDates = dates, thinnedFrom }: AxisDates, sides: Sides): HorizontalAxis {
  const width = sides.right - sides.left;
  const ticks = dateAxisTicks(tickDates, width, thinnedFrom, mode);
  // An axis of years reaches past the values to whole years, and names each of them, in several rows when they are many.
  const yearly = mode === "years";
  const xDate = datePosition(yearly ? [ticks[0].date, ticks.at(-1)!.date] : range, sides);
  const rows = yearly ? Math.max(1, Math.ceil(((ticks.length - 1) * 66) / width)) : 1;
  return { xDate, extraHeight: (rows - 1) * 16, draw: (svg, bottom) => drawDateAxis(svg, ticks, { xDate, bottom }, rows) };
}

function spacedTicks({ monthly }: SpacedDates, dates: string[]): DateTick[] {
  const named = monthly ? dates.filter(isNewMonth) : dates;
  return named.map((date) => ({ date, text: monthText(date) }));
}

function positionTicks({ positions }: NamedPositions): DateTick[] {
  return positions.flatMap(({ axisText }, index) => (axisText === undefined ? [] : [{ date: positionDay(index), text: axisText }]));
}

function namedPositions({ positions }: NamedPositions): NamedPosition[] {
  return positions.flatMap(({ key, name }, index) => (name === undefined ? [] : [{ key, name, date: positionDay(index) }]));
}

/** The horizontal axis that a chart asks for. */
export function horizontalAxis(setting: DateAxis = "observations", axisDates: AxisDates, sides: Sides): HorizontalAxis {
  if (typeof setting === "string") return calendarAxis(setting, axisDates, sides);
  const xDate = datePosition(axisDates.range, sides);
  const ticks = setting.kind === "positions" ? positionTicks(setting) : spacedTicks(setting, axisDates.dates);
  const positions = setting.kind === "positions" ? namedPositions(setting) : undefined;
  return { xDate, extraHeight: 0, positions, draw: (svg, bottom) => drawSpacedNames(svg, ticks, setting, { xDate, right: sides.right, bottom }) };
}

/** Approved chart geometry and axis placement. */
export function endLabelPositions(ends: { text: string; y: number }[], top: number, bottom: number, gap = 36) {
  const placements: { nameLines: string[]; labelY: number }[] = [];
  ends.forEach((end, index) => {
    const nameLines = [""];
    end.text.split(" ").forEach((word) => {
      const last = nameLines.length - 1;
      if ((nameLines[last] + " " + word).length > 19 && nameLines[last]) nameLines.push(word);
      else nameLines[last] += (nameLines[last] ? " " : "") + word;
    });
    // Wrapped name rows sit above the anchor, so the next block needs their extra height.
    const extraHeight = (nameLines.length - 1) * END_LABEL_LINE_HEIGHT;
    const minimum = top + 12 + extraHeight;
    const previous = index ? placements[index - 1].labelY + gap + extraHeight : minimum;
    placements.push({ nameLines, labelY: Math.max(minimum, end.y, previous) });
  });
  const excess = Math.max(0, (placements.at(-1)?.labelY ?? 0) + 12 - bottom);
  return placements.map((placement) => ({ ...placement, labelY: placement.labelY - excess }));
}

/** Approved chart geometry and axis placement. */
export function endLabelHorizontalPosition(endX: number, right: number, textWidth: number, atPoint = false) {
  if (!atPoint || right - endX < 24) return { x: right + 10, anchor: "start" };
  if (endX + 10 + textWidth <= right) return { x: endX + 10, anchor: "start" };
  return { x: endX - 10, anchor: "end" };
}

export function drawEndLabels(svg: Shape, lines: RenderLine[], geometry: Geometry, gap = 36) {
  const { xDate, y, top, bottom, right } = geometry;
  const ends = lines.map((line) => ({ line, y: y(lineEnd(line)[1]) })).sort((a, b) => a.y - b.y);
  const placements = endLabelPositions(
    ends.map((end) => ({ text: end.line.endLabel ?? end.line.name, y: end.y })),
    top,
    bottom,
    gap,
  );
  ends.forEach((end, index) => {
    const last = lineEnd(end.line);
    const endX = xDate(last[0]);
    const { labelY, nameLines } = placements[index];
    const valueText = end.line.format(last[1]);
    const textWidth = Math.max(...nameLines.map((text) => text.length * 7.2), valueText.length * 8);
    const { x, anchor } = endLabelHorizontalPosition(endX, right, textWidth, end.line.endLabelAtPoint);
    nameLines.forEach((text, index) => svg.children.push(labelShape(x, labelY - 9 - (nameLines.length - 1 - index) * END_LABEL_LINE_HEIGHT, text, { sans: true, size: 12, anchor })));
    svg.children.push(labelShape(x, labelY + 9, valueText, { size: 13, strong: true, anchor }));
    if (!showsEndDot(end.line)) return;
    svg.children.push(shape("circle", { cx: endX, cy: end.y, r: 6, fill: "var(--d-surface)" }));
    svg.children.push(shape("circle", { cx: endX, cy: end.y, r: 4, fill: end.line.color }));
  });
}
/** Approved chart geometry and axis placement. */
export function drawCycleMarks(svg: Shape, marks: CycleMark[], line: RenderLine, geometry: Geometry) {
  const { xDate, y, left, right, top, bottom, phone } = geometry;
  const placements = marks.map((mark, index) => {
    const monthly = line.rows.find((row) => row[0] === mark.date) || line.rows.findLast((row) => row[0] <= mark.date) || line.rows[0];
    const pointX = xDate(monthly[0]);
    const pointY = y(monthly[1]);
    const above = index === 0 || index === marks.length - 1;
    let stemY = pointY + (above ? -34 : 34);
    if (stemY < top + 26) stemY = pointY + 34;
    if (stemY > bottom - 26) stemY = pointY - 34;
    const textWidth = Math.max(mark.title.length * 6.4, 130);
    const anchor = pointX > (left + right) / 2 ? "end" : "start";
    const textX = pointX + (anchor === "end" ? 4 : -4);
    const boxLeft = anchor === "end" ? textX - textWidth : textX;
    return { mark, index, pointX, pointY, stemY, textX, anchor, boxLeft, boxRight: boxLeft + textWidth, numbered: phone || textWidth > right - left };
  });
  placements.forEach((entry, index) => {
    placements.slice(index + 1).forEach((other) => {
      const horizontalTouch = entry.boxRight + 12 > other.boxLeft && other.boxRight + 12 > entry.boxLeft;
      if (horizontalTouch && Math.abs(entry.stemY - other.stemY) < 50) {
        entry.numbered = true;
        other.numbered = true;
      }
    });
  });
  placements.forEach((entry) => {
    const { mark, index, pointX, pointY, stemY, textX, anchor, numbered } = entry;
    const above = stemY < pointY;
    svg.children.push(shape("line", { x1: pointX, x2: pointX, y1: pointY + (above ? -7 : 7), y2: stemY + (above ? 12 : -12), stroke: "var(--d-text)", "stroke-width": 1 }));
    svg.children.push(shape("circle", { cx: pointX, cy: pointY, r: 5, fill: "var(--d-surface)", stroke: "var(--d-text)", "stroke-width": 1.5 }));
    if (numbered) {
      svg.children.push(shape("circle", { cx: pointX, cy: stemY, r: 10, fill: "var(--d-surface)", stroke: "var(--d-text)", "stroke-width": 1.5 }));
      svg.children.push(labelShape(pointX, stemY + 4, String(index + 1), { anchor: "middle", size: 12, strong: true }));
      return;
    }
    const textY = stemY + (above ? 2 : 6);
    svg.children.push(labelShape(textX, textY, mark.title, { anchor, sans: true, size: 12.5, strong: true }));
    svg.children.push(labelShape(textX, textY + (above ? -16 : 16), monthText(mark.date) + " · " + percent(mark.value), { anchor }));
  });
}

/** Approved chart geometry and axis placement. */
export function clipRowsToDomain(rows: Point[], start: string, end: string, stepped = false) {
  const clipped = rows.filter((row) => row[0] >= start && row[0] <= end);
  const previous = rows.findLast((row) => row[0] < start);
  const following = rows.find((row) => row[0] >= start);
  if (previous && following && following[0] !== start) {
    const ratio = (Date.parse(start) - Date.parse(previous[0])) / (Date.parse(following[0]) - Date.parse(previous[0]));
    const value = stepped ? previous[1] : previous[1] + ratio * (following[1] - previous[1]);
    clipped.unshift([start, value]);
  }
  return clipped;
}
