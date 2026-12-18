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

/** One series as the chart draws it: the observations inside the period, with the Selic target drawn as steps, and no more points than the chart can show. */
export function chartLine(item: DisplaySeries, period: Period, maxPoints = HISTORY_POINT_CAP): ChartLine {
  const stepped = item.key === "selic_meta";
  // The cutoff date is worked out once for the whole line; working it out per point made a series page spend most of its time on dates.
  const inPeriod = periodPoints(item.points, period);
  return { key: item.key, name: item.label, unit: item.unit, points: thinPoints(inPeriod, maxPoints, stepped), stepped };
}

/**
 * Reduces a line to at most `maxPoints` while keeping its shape: the first and last point, and every local peak and trough.
 * A line already within the cap is returned as it is.
 * The tooltip reads a thinned secondary line at the nearest kept point at or before the hovered date, which can be a few days earlier under the longest period.
 */
export function thinPoints(points: Point[], maxPoints: number, stepped: boolean): Point[] {
  if (points.length <= maxPoints) return points;
  if (stepped) return thinStepped(points, maxPoints);
  return keepBucketExtremes(points, maxPoints);
}

/** One bucket of consecutive points per pair of output points, keeping the lowest and the highest point of each bucket and both ends. */
function keepBucketExtremes(points: Point[], maxPoints: number): Point[] {
  const bucketCount = Math.floor((maxPoints - 2) / 2);
  const inner = points.length - 2;
  const kept: Point[] = [points[0]];
  for (let bucket = 0; bucket < bucketCount; bucket++) {
    const start = 1 + Math.floor((bucket * inner) / bucketCount);
    const end = 1 + Math.floor(((bucket + 1) * inner) / bucketCount);
    let lowest = start;
    let highest = start;
    for (let index = start + 1; index < end; index++) {
      if (points[index][1] < points[lowest][1]) lowest = index;
      if (points[index][1] > points[highest][1]) highest = index;
    }
    const inOrder = lowest <= highest ? [lowest, highest] : [highest, lowest];
    kept.push(points[inOrder[0]]);
    if (inOrder[1] !== inOrder[0]) kept.push(points[inOrder[1]]);
  }
  kept.push(points[points.length - 1]);
  return kept;
}

/**
 * A stepped line only changes at the rows whose value differs from the row before, so those rows are all kept and the rows between them are spread evenly.
 * Spreading them keeps the points evenly spaced in time, which the hover reading relies on.
 */
function thinStepped(points: Point[], maxPoints: number): Point[] {
  const lastIndex = points.length - 1;
  const isChange = (index: number) => index === 0 || points[index][1] !== points[index - 1][1];
  const changeCount = points.reduce((count, _, index) => count + (isChange(index) ? 1 : 0), 0);
  const fillerBudget = maxPoints - changeCount - 1;
  // Only reached when a stepped line changes more often than the chart can draw; then its overall shape matters more than exact step dates.
  if (fillerBudget < 1) return keepBucketExtremes(points.filter((_, index) => isChange(index) || index === lastIndex), maxPoints);
  const stride = Math.ceil(points.length / fillerBudget);
  return points.filter((_, index) => isChange(index) || index % stride === 0 || index === lastIndex);
}
