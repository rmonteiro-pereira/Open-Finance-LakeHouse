import type { Point } from "../domain/numbers";
import type { CycleMark } from "./chart-settings";
import { axisTickIndexes, DATE_LABEL_SPACING_PX, type ThinnedFrom } from "../domain/chart-line";
import { labelShape, shape, type Shape } from "./chart-shapes";
import { monthText, type RenderLine, type Geometry } from "./chart-rendering";
import { number } from "../domain/numbers";
import { lineEnd, showsEndDot } from "./chart-marks";

export type DateAxis = "observations" | "calendar" | "years";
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
export function dateAxisTicks(dates: string[], width: number, thinnedFrom?: ThinnedFrom, mode: DateAxis = "observations"): DateTick[] {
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

/** Stagger dense annual labels instead of hiding years or clipping their text. */
export function drawDateAxis(svg: Shape, ticks: DateTick[], geometry: Geometry, rows = 1) {
  ticks.forEach((tick, index) => {
    let anchor = "middle";
    if (index === 0) anchor = "start";
    else if (index === ticks.length - 1) anchor = "end";
    const labelY = geometry.bottom + 22 + (index % rows) * 16;
    svg.children.push(labelShape(geometry.xDate(tick.date), labelY, tick.text, { anchor }));
  });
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
/** Approved chart geometry and axis placement. */
export function valueAtDate(rows: Point[], date: string, stepped = false) {
  const previous = rows.findLast((row) => row[0] <= date);
  const following = rows.find((row) => row[0] >= date);
  if (!previous) return following?.[1] ?? 0;
  if (!following || stepped || previous[0] === date) return previous[1];
  const ratio = (Date.parse(date) - Date.parse(previous[0])) / (Date.parse(following[0]) - Date.parse(previous[0]));
  return previous[1] + ratio * (following[1] - previous[1]);
}
