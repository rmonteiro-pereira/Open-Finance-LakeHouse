import type { Point } from "../domain/numbers";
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
  /** What the chart shows, for its accessible name. */
  chartName: string;
  /** The key of each stop of the tooltip. */
  keys: string[];
  /** The stop nearest to a horizontal place in the window. */
  stopAt: (clientX: number) => number;
  /** The stop that the tooltip shows, or would show first. */
  selectedStop: () => number;
  onChoosePosition: ChoosePosition;
};

/** A click anywhere in the drawing chooses the nearest place. With the keyboard the arrows move the tooltip, and Enter or the space bar chooses the place it shows. */
export function makePositionsChoosable(plot: HTMLElement, svg: SVGSVGElement, { chartName, keys, stopAt, selectedStop, onChoosePosition }: PositionChoice) {
  const readWithArrows = plot.onkeydown;
  function pressKey(event: KeyboardEvent) {
    if (event.key !== "Enter" && event.key !== " ") {
      readWithArrows?.call(plot, event);
      return;
    }
    event.preventDefault();
    onChoosePosition(keys[selectedStop()]);
  }
  svg.addEventListener("click", (event) => onChoosePosition(keys[stopAt(event.clientX)]));
  plot.onkeydown = pressKey;
  plot.setAttribute("aria-label", `${chartName}. Use as setas para consultar os valores e Enter para escolher.`);
}
