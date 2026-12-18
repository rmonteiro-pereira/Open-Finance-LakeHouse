import type { Point } from "./numbers";
import type { DisplaySeries } from "./series";

/**
 * A prepared series as it sits in the release cache: everything but the observations as plain fields, and the observations as one JSON string.
 * Decoding a cache entry costs time for every object it holds, and the observations are most of them, so a page that shows four series
 * should not pay for the other thirty. A string is cheap to decode and is parsed only when a series' points are read.
 * The points must be finite numbers: JSON turns NaN and Infinity into null, which is safe only because the snapshot reader drops them.
 * Passing a series to a client component or to a cached function reads its points, so it parses them.
 */
export type StoredSeries = Omit<DisplaySeries, "points"> & { pointsJson: string };

/** The cacheable form of a prepared series. */
export function packSeries(item: DisplaySeries): StoredSeries {
  const { points, ...fields } = item;
  return { ...fields, pointsJson: JSON.stringify(points) };
}

/** The series back as the pages use it, with `points` parsed on first read and kept. */
export function unpackSeries(stored: StoredSeries): DisplaySeries {
  const { pointsJson, ...fields } = stored;
  let parsed: Point[] | undefined;
  return Object.defineProperty(fields, "points", {
    enumerable: true,
    get: () => (parsed ??= JSON.parse(pointsJson) as Point[]),
    set: (value: Point[]) => {
      parsed = value;
    },
  }) as DisplaySeries;
}
