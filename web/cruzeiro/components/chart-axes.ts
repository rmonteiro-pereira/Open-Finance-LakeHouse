import type { Point } from "../domain/numbers";
import type { CycleMark } from "./chart";
import { axisTickIndexes, type ThinnedFrom } from "../domain/chart-line";
import { node, label, monthText, type RenderLine, type Geometry } from "./chart-rendering";
import { number } from "../domain/numbers";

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
/** Approved chart geometry and axis placement. */
export function drawEndLabels(svg: SVGElement, lines: RenderLine[], geometry: Geometry) {
  const { xDate, y, top, bottom, right } = geometry;
  const ends = lines.map((line) => ({ line, y: y(line.rows.at(-1)![1]), labelY: 0 })).sort((a, b) => a.y - b.y);
  ends.forEach((end, index) => {
    end.labelY = Math.max(top + 12, end.y, index ? ends[index - 1].labelY + 36 : top + 12);
  });
  const excess = Math.max(0, ends.at(-1)!.labelY + 12 - bottom);
  ends.forEach((end) => {
    const last = end.line.rows.at(-1)!;
    const endX = xDate(last[0]);
    const labelY = end.labelY - excess;
    const nameLines = [""];
    end.line.name.split(" ").forEach((word) => {
      const last = nameLines.length - 1;
      if ((nameLines[last] + " " + word).length > 19 && nameLines[last]) nameLines.push(word);
      else nameLines[last] += (nameLines[last] ? " " : "") + word;
    });
    nameLines.forEach((text, index) => svg.append(label(right + 10, labelY - 9 - (nameLines.length - 1 - index) * 14, text, { sans: true, size: 12 })));
    svg.append(label(right + 10, labelY + 9, end.line.format(last[1]), { size: 13, strong: true }));
    svg.append(node("circle", { cx: endX, cy: end.y, r: 6, fill: "var(--d-surface)" }));
    svg.append(node("circle", { cx: endX, cy: end.y, r: 4, fill: end.line.color }));
  });
}
/** Approved chart geometry and axis placement. */
export function drawCycleMarks(svg: SVGElement, marks: CycleMark[], line: RenderLine, geometry: Geometry) {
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
    svg.append(node("line", { x1: pointX, x2: pointX, y1: pointY + (above ? -7 : 7), y2: stemY + (above ? 12 : -12), stroke: "var(--d-text)", "stroke-width": 1 }));
    svg.append(node("circle", { cx: pointX, cy: pointY, r: 5, fill: "var(--d-surface)", stroke: "var(--d-text)", "stroke-width": 1.5 }));
    if (numbered) {
      svg.append(node("circle", { cx: pointX, cy: stemY, r: 10, fill: "var(--d-surface)", stroke: "var(--d-text)", "stroke-width": 1.5 }));
      svg.append(label(pointX, stemY + 4, String(index + 1), { anchor: "middle", size: 12, strong: true }));
      return;
    }
    const textY = stemY + (above ? 2 : 6);
    svg.append(label(textX, textY, mark.title, { anchor, sans: true, size: 12.5, strong: true }));
    svg.append(label(textX, textY + (above ? -16 : 16), monthText(mark.date) + " · " + percent(mark.value), { anchor }));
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
