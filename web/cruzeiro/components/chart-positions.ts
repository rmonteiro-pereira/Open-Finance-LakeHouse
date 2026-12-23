import type { Point } from "../domain/numbers";
import { makeChoosable } from "./chart-choice";
import { node } from "./chart-elements";
import type { Inspector } from "./chart-inspector";
import type { AxisPosition, ChoosePosition, SeriesChartSettings, ValueRange } from "./chart-settings";

const DAY = 86_400_000;

/** The drawing code places everything by date. Evenly spaced places are drawn as consecutive days, which are never shown. */
export function positionDay(index: number): string {
  return new Date(index * DAY).toISOString().slice(0, 10);
}

/** Every key has to be a place of the axis, because a value at an unknown place would vanish without a word. */
function requirePlaces(keys: string[], positions: AxisPosition[]) {
  const unknown = keys.find((key) => !positions.some((position) => position.key === key));
  if (unknown !== undefined) throw new Error(`The axis of this chart has no position "${unknown}"`);
}

/** One point for each place, in the order of the axis. A place without a value has NaN, so that no line runs over it and no tooltip repeats the value before it. */
function pointsAtEveryPlace(points: Point[], positions: AxisPosition[]): Point[] {
  requirePlaces(
    points.map(([key]) => key),
    positions,
  );
  const values = new Map(points);
  return positions.map(({ key }, index) => [positionDay(index), values.get(key) ?? NaN]);
}

function rangeAtEveryPlace({ points, stepped }: ValueRange, positions: AxisPosition[]): ValueRange {
  const edge = (side: 1 | 2) =>
    pointsAtEveryPlace(
      points.map((point) => [point[0], point[side]]),
      positions,
    );
  const highest = edge(2);
  return { stepped, points: edge(1).map(([day, low], index) => [day, low, highest[index][1]]) };
}

/** Exchange the keys of a chart with named positions for the days that stand for them. Other charts stay as they are. */
export function placeOnPositions(settings: SeriesChartSettings): SeriesChartSettings {
  const { dateAxis, lines, marks, annotations = {} } = settings;
  if (typeof dateAxis === "string" || dateAxis.kind !== "positions") return settings;
  const { positions } = dateAxis;
  if (marks.length || annotations.decisions || lines.some((line) => line.dots?.length)) {
    throw new Error("Dots, decisions and cycle marks need real dates, and this chart has named positions");
  }
  const { dayMark, valueRange } = annotations;
  if (dayMark) requirePlaces([dayMark.date], positions);
  const placedAnnotations = {
    ...annotations,
    dayMark: dayMark && { ...dayMark, date: positionDay(positions.findIndex(({ key }) => key === dayMark.date)) },
    valueRange: valueRange && rangeAtEveryPlace(valueRange, positions),
  };
  const placedLines = lines.map((line) => ({ ...line, points: pointsAtEveryPlace(line.points, positions) }));
  return { ...settings, lines: placedLines, annotations: placedAnnotations, dateDomain: [positionDay(0), positionDay(positions.length - 1)] };
}

type PositionChoice = {
  /** The key of each named place, in the order in which the tooltip stops at them. */
  keys: string[];
  /** Where the places are and what the tooltip says there. */
  inspector: Inspector;
  /** The two sides of the plot. */
  left: number;
  right: number;
  chosenPosition?: string;
  onChoosePosition: ChoosePosition;
  /** The stop nearest to a horizontal place in the window. */
  stopAt: (clientX: number) => number;
  /** Show and hide the values at a horizontal position. */
  showAt: (x: number) => void;
  hide: () => void;
};

/**
 * The column of each place, up to the middle between it and its neighbours, so that a click in it means the same as the nearest place.
 * The first and the last column are as wide on their outer side as on the inner one, within the plot, so that the outline of the focus stays around its place.
 */
function placeColumns(centres: number[], left: number, right: number): { start: number; end: number }[] {
  const middles = centres.slice(1).map((centre, index) => (centres[index] + centre) / 2);
  return centres.map((centre, index) => {
    // A single place has no neighbour and takes the whole plot.
    const middleBefore = middles[index - 1] ?? middles[index] ?? Infinity;
    const middleAfter = middles[index] ?? middles[index - 1] ?? Infinity;
    return { start: Math.max(left, centre - Math.abs(centre - middleBefore)), end: Math.min(right, centre + Math.abs(centre - middleAfter)) };
  });
}

/** Let people choose one of the named places. Each has a transparent column over the plot, and a click anywhere else in the drawing chooses the nearest place. */
export function makePositionsChoosable(plot: HTMLElement, svg: SVGSVGElement, choice: PositionChoice, focusedKey: string | null) {
  const { keys, inspector, left, right, chosenPosition, onChoosePosition, stopAt, showAt, hide } = choice;
  const { x, top, bottom, name, describe } = inspector;
  const columns = placeColumns(
    keys.map((_, index) => x(index)),
    left,
    right,
  );
  const options = keys.map((key, index) => {
    const { start, end } = columns[index];
    const element = node("rect", { x: start, y: top, width: end - start, height: bottom - top, fill: "transparent", "data-position": key });
    svg.append(element);
    const spoken = describe(index)
      .map(({ text }) => text)
      .join(", ");
    return { key, element, spoken, x: x(index) };
  });
  const groupName = `${name}. Use as setas para percorrer as posições e Enter para escolher uma.`;
  const optionNear = (event: MouseEvent) => keys[stopAt(event.clientX)];
  makeChoosable(plot, svg, { options, chosenKey: chosenPosition, groupName, optionNear, onChoose: onChoosePosition, showAt, hide }, focusedKey);
}
