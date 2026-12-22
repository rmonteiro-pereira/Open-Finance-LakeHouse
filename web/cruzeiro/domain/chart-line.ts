import type { ChartLine } from "../components/chart-settings";
import type { DisplaySeries } from "./series";
import { periodPoints, type Period, type Point } from "./numbers";

/**
 * Most points one history line sends to the browser.
 * The widest history plot is about 1160 px at a 1920 px window and its line is about 1000 px, so 2000 points is two per pixel.
 * Past that the extra points fall on pixels that are already drawn, and only make the page and its data heavier.
 */
export const HISTORY_POINT_CAP = 2000;
/** The small related charts are at most about 550 px wide at a 1920 px window, so the same two points per pixel is 1000. */
export const COMPACT_POINT_CAP = 1000;

/** The date axis puts one label per this many pixels. */
export const DATE_LABEL_SPACING_PX = 88;
/** Most date labels an axis shows, one per `DATE_LABEL_SPACING_PX` up to this many. The axis rule and the positions that thinning keeps both come from this one number. */
const MOST_DATE_LABELS = 18;

/**
 * Where a thinned line sat in the full line, present only when the line was thinned.
 * `positions[i]` is the index, in the full in-period line, of `points[i]`; `count` is the length of that full line.
 * Only the first line's value is read, to place the date axis on the same dates as the full line.
 */
export type ThinnedFrom = { count: number; positions: number[] };

/**
 * The positions of the date labels along an axis of `count` points drawn `width` px wide: about one label per 88 px, counted by position and not by date.
 * A thinned line keeps the original position of each point, so the labels fall on the same dates as on the full line.
 */
export function axisTickIndexes(count: number, width: number): number[] {
  const labels = Math.min(MOST_DATE_LABELS, Math.max(2, Math.floor(width / DATE_LABEL_SPACING_PX)));
  const every = Math.max(1, Math.ceil(count / labels));
  const indexes = [0];
  for (let index = every; index < count - 1; index += every) indexes.push(index);
  if (count - 1 - indexes.at(-1)! < every * 0.9 && indexes.length > 1) indexes.pop();
  if (count > 1) indexes.push(count - 1);
  return indexes;
}

/** Every position that could hold a date label at any width the chart is drawn at. */
function possibleTickIndexes(count: number): Set<number> {
  const positions = new Set<number>();
  for (let labels = 2; labels <= MOST_DATE_LABELS; labels++) axisTickIndexes(count, labels * DATE_LABEL_SPACING_PX).forEach((index) => positions.add(index));
  return positions;
}

/** One series as the chart draws it: the observations inside the period, with the Selic target drawn as steps, and no more points than the chart can show. */
export function chartLine(item: DisplaySeries, period: Period, maxPoints = HISTORY_POINT_CAP): ChartLine {
  const stepped = item.key === "selic_meta";
  // The cutoff date is worked out once for the whole line; working it out per point made a series page spend most of its time on dates.
  const inPeriod = periodPoints(item.points, period);
  const kept = keptPositions(inPeriod, maxPoints, stepped);
  const line: ChartLine = { key: item.key, name: item.label, unit: item.unit, points: inPeriod, stepped };
  if (!kept) return line;
  return { ...line, points: kept.map((position) => inPeriod[position]), thinnedFrom: { count: inPeriod.length, positions: kept } };
}

/**
 * The positions of the points to keep, in order, or null when the line already fits `maxPoints`. Positions that can hold a date label are always kept.
 * The tooltip reads a thinned secondary line at the nearest kept point at or before the hovered date, which can be a few days earlier under the longest period.
 */
function keptPositions(points: Point[], maxPoints: number, stepped: boolean): number[] | null {
  if (points.length <= maxPoints) return null;
  const labelled = possibleTickIndexes(points.length);
  const shape = stepped ? steppedPositions(points, maxPoints - labelled.size) : bucketExtremePositions(points, maxPoints - labelled.size);
  return [...new Set([...shape, ...labelled])].sort((first, second) => first - second);
}

/** One bucket of consecutive points per pair of output points, keeping the lowest and the highest point of each bucket and both ends. */
function bucketExtremePositions(points: Point[], maxPoints: number, candidates?: number[]): number[] {
  const positions = candidates ?? points.map((_, index) => index);
  const bucketCount = Math.max(1, Math.floor((maxPoints - 2) / 2));
  const inner = positions.length - 2;
  const kept: number[] = [positions[0]];
  for (let bucket = 0; bucket < bucketCount; bucket++) {
    const start = 1 + Math.floor((bucket * inner) / bucketCount);
    const end = 1 + Math.floor(((bucket + 1) * inner) / bucketCount);
    let lowest = start;
    let highest = start;
    for (let index = start + 1; index < end; index++) {
      if (points[positions[index]][1] < points[positions[lowest]][1]) lowest = index;
      if (points[positions[index]][1] > points[positions[highest]][1]) highest = index;
    }
    kept.push(positions[Math.min(lowest, highest)]);
    if (lowest !== highest) kept.push(positions[Math.max(lowest, highest)]);
  }
  kept.push(positions[positions.length - 1]);
  return kept;
}

/**
 * A stepped line only changes at the rows whose value differs from the row before, so those rows are all kept and the rows between them are spread evenly.
 * Spreading them leaves values to inspect along the flat stretches between changes.
 */
function steppedPositions(points: Point[], maxPoints: number): number[] {
  const lastIndex = points.length - 1;
  const isChange = (index: number) => index === 0 || points[index][1] !== points[index - 1][1];
  const changes = points.flatMap((_, index) => (isChange(index) || index === lastIndex ? [index] : []));
  const fillerBudget = maxPoints - changes.length - 1;
  // Only reached when a stepped line changes more often than the chart can draw; then its overall shape matters more than exact step dates.
  if (fillerBudget < 1) return bucketExtremePositions(points, maxPoints, changes);
  const stride = Math.ceil(points.length / fillerBudget);
  return points.flatMap((_, index) => (isChange(index) || index % stride === 0 || index === lastIndex ? [index] : []));
}

/** Apply the history chart's period and point cap to a public line outside the macro catalog. */
export function cappedChartLine(line: ChartLine, period: Period): ChartLine {
  const points = periodPoints(line.points, period);
  const kept = keptPositions(points, HISTORY_POINT_CAP, line.stepped ?? false);
  if (!kept) return { ...line, points };
  return { ...line, points: kept.map((position) => points[position]), thinnedFrom: { count: points.length, positions: kept } };
}

/** Locate the closest drawn point on an axis that also contains dates without observations. */
export function nearestPointIndex(positions: number[], position: number): number {
  let low = 0;
  let high = positions.length - 1;
  while (low < high) {
    const middle = Math.floor((low + high) / 2);
    if (positions[middle] < position) low = middle + 1;
    else high = middle;
  }
  if (low > 0 && position - positions[low - 1] <= positions[low] - position) return low - 1;
  return low;
}

/** The dot closest to a position. Dots of a scatter chart have no order along either axis, so all of them are compared. */
export function nearestDotIndex(dots: { x: number; y: number }[], x: number, y: number): number {
  const distances = dots.map((dot) => Math.hypot(dot.x - x, dot.y - y));
  return distances.indexOf(Math.min(...distances));
}
