import type { ChartLine } from "../components/chart";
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

/** The widest line the chart draws is under 1600 px, which fits at most 18 date labels (one per 88 px). */
const MOST_DATE_LABELS = 18;

/**
 * The positions of the date labels along an axis of `count` points drawn `width` px wide: about one label per 88 px, counted by position and not by date.
 * A thinned line keeps the original position of each point, so the labels fall on the same dates as on the full line.
 */
export function axisTickIndexes(count: number, width: number): number[] {
  const every = Math.max(1, Math.ceil(count / Math.max(2, Math.floor(width / 88))));
  const indexes = [0];
  for (let index = every; index < count - 1; index += every) indexes.push(index);
  if (count - 1 - indexes.at(-1)! < every * 0.9 && indexes.length > 1) indexes.pop();
  if (count > 1) indexes.push(count - 1);
  return indexes;
}

/** Every position that could hold a date label at any width the chart is drawn at. */
function possibleTickIndexes(count: number): Set<number> {
  const positions = new Set<number>();
  for (let labels = 2; labels <= MOST_DATE_LABELS; labels++) axisTickIndexes(count, labels * 88).forEach((index) => positions.add(index));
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
  return { ...line, points: kept.map((position) => inPeriod[position]), source: { count: inPeriod.length, positions: kept } };
}

/**
 * Reduces a line to at most `maxPoints` while keeping its shape: the first and last point, and every local peak and trough.
 * A line already within the cap is returned as it is.
 * The tooltip reads a thinned secondary line at the nearest kept point at or before the hovered date, which can be a few days earlier under the longest period.
 */
export function thinPoints(points: Point[], maxPoints: number, stepped: boolean): Point[] {
  const kept = keptPositions(points, maxPoints, stepped);
  return kept ? kept.map((position) => points[position]) : points;
}

/** The positions of the points to keep, in order, or null when the line already fits. Positions that can hold a date label are always kept. */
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
 * Spreading them keeps the points evenly spaced in time, which the hover reading relies on.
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
