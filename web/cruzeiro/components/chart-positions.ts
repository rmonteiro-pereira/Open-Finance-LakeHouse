import type { AxisPosition, ChoosePosition, SeriesChartSettings } from "./chart-settings";

const DAY = 86_400_000;

/** The drawing code places everything by date. Evenly spaced places are drawn as consecutive days, which are never shown. */
export function positionDay(index: number): string {
  return new Date(index * DAY).toISOString().slice(0, 10);
}

function dayByKey(positions: AxisPosition[]): (key: string) => string {
  const days = new Map(positions.map(({ key }, index) => [key, positionDay(index)]));
  return (key) => {
    const day = days.get(key);
    if (day === undefined) throw new Error(`The axis of this chart has no position "${key}"`);
    return day;
  };
}

/** Exchange the keys of a chart with named positions for the days that stand for them. Other charts stay as they are. */
export function placeOnPositions(settings: SeriesChartSettings): SeriesChartSettings {
  const { dateAxis, annotations } = settings;
  if (typeof dateAxis === "string" || dateAxis.kind !== "positions") return settings;
  const dayOf = dayByKey(dateAxis.positions);
  const lines = settings.lines.map((line) => ({ ...line, points: line.points.map(([key, value]) => [dayOf(key), value] as const) }));
  const dayMark = annotations?.dayMark && { ...annotations.dayMark, date: dayOf(annotations.dayMark.date) };
  const range = annotations?.valueRange;
  const valueRange = range && { ...range, points: range.points.map(([key, low, high]) => [dayOf(key), low, high] as const) };
  return { ...settings, lines, annotations: { ...annotations, dayMark, valueRange }, dateDomain: [positionDay(0), positionDay(dateAxis.positions.length - 1)] };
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
