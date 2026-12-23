import { dateLabel, type Point } from "../domain/numbers";
import { hasValue, lineSteps, type PlacedDot } from "./chart-marks";
import type { Inspector, TooltipText } from "./chart-inspector";
import type { DrawnParts, Geometry, RenderLine } from "./chart-rendering";

/** Where the tooltip of a chart stops, and what it says there. */
type Readout = Pick<Inspector, "x" | "count" | "describe" | "dates" | "dotKeys" | "stopAt">;

/** A place of the tooltip on the horizontal axis, and the text it starts with there. */
export type AxisStop = { date: string; name: string };

/**
 * One dot in words, for people who hear the chart: the texts of the tooltip, with the name, date and value first when the
 * page left them out, and the earlier value that the stem shows only as a drawing.
 */
export function dotDescription(placed: PlacedDot): string {
  const { dot, line } = placed;
  const format = line.precise ?? line.format;
  const texts = describeDot(placed).map(({ text }) => text);
  const isUnsaid = (fact: string) => !texts.some((text) => text.includes(fact));
  const facts = [dot.name, dateLabel(dot.date), format(dot.value)].filter(isUnsaid);
  const earlier = dot.earlier !== undefined && isUnsaid(format(dot.earlier)) ? [`Antes: ${format(dot.earlier)}`] : [];
  return [...facts, ...texts, ...earlier].join(", ");
}

/** What the tooltip needs to draw a sample of a line. */
export function lineSample({ color, dash, width }: Pick<TooltipText, "color" | "dash" | "width">): Omit<TooltipText, "text"> {
  return { color, dash, width };
}

/** The first text of a dot carries the sample of its line. A line without a stroke has nothing to sample, and its dots are told by their names. */
function describeDot({ dot, line }: PlacedDot): TooltipText[] {
  const format = line.precise ?? line.format;
  const texts = dot.details ?? [`${line.hideStroke ? dateLabel(dot.date) : dot.name}: ${format(dot.value)}`];
  return texts.map((text, index) => (index || line.hideStroke ? { text } : { text, ...lineSample(line) }));
}

/** A line as the tooltip reads it. */
export type ReadLine = Pick<RenderLine, "name" | "rows" | "format" | "precise" | "dash" | "width"> & { color?: string; noteAt?: (date: string) => string };

function readValue(line: ReadLine, row: Point | undefined, unavailableLabel = "sem dado"): TooltipText {
  const value = row && hasValue(row) ? (line.precise ?? line.format)(row[1]) + (line.noteAt?.(row[0]) ?? "") : unavailableLabel;
  return { text: `${line.name}: ${value}`, ...lineSample(line) };
}

function rowAt({ rows }: ReadLine, date: string): Point | undefined {
  return rows.find((row) => row[0] === date);
}

/** A long line is thinned, and a slow one has few dates. Between two of its points it keeps the last value. */
function latestRow({ rows }: ReadLine, date: string): Point | undefined {
  return rows.findLast((row) => row[0] <= date);
}

/** The tooltip stops at each date or named place and reads every line there, and the decision of that date. */
function axisReadout({ readLines, frame, options }: DrawnParts, stops: AxisStop[]): Readout {
  const { unavailableLabel, tooltipLines, annotations = {} } = options;
  const { decisions: marked, toldDecisions = [] } = annotations;
  const decisionsFirst = !marked || marked.detailFirst;
  function valuesAt(date: string): TooltipText[] {
    if (tooltipLines) return tooltipLines.map((line) => readValue(line, rowAt(line, date), unavailableLabel));
    return readLines.map((line) => readValue(line, latestRow(line, date), unavailableLabel));
  }
  function describe(index: number): TooltipText[] {
    const { date, name } = stops[index];
    const title = { text: name, strong: true };
    const decisions = (marked?.marks ?? toldDecisions).filter((mark) => mark.date === date).map(({ detail }) => ({ text: detail }));
    return decisionsFirst ? [title, ...decisions, ...valuesAt(date)] : [title, ...valuesAt(date), ...decisions];
  }
  return { x: (index) => frame.xDate(stops[index].date), count: stops.length, describe, dates: stops.map(({ date }) => date) };
}

/** The tooltip stops at each dot. Dots of several lines at one date share a stop. */
function dotReadout({ dots, readLines, options }: DrawnParts): Readout {
  const stops = [...new Set(dots.map((dot) => dot.x))].sort((first, second) => first - second);
  function describe(index: number): TooltipText[] {
    const here = dots.filter((dot) => dot.x === stops[index]);
    const [{ dot, line }] = here;
    const title = { text: line.hideStroke ? dot.name : dateLabel(dot.date), strong: true };
    if (!options.annotations?.nameMissingValues) return [title, ...here.flatMap(describeDot)];
    const everyLine = readLines.flatMap((read) => {
      const own = here.filter((placed) => placed.line === read);
      return own.length ? own.flatMap(describeDot) : [readValue(read, rowAt(read, dot.date), options.unavailableLabel)];
    });
    return [title, ...everyLine];
  }
  const dotKeys = stops.map((stop) => dots.find((dot) => dot.x === stop)!.dot.key);
  return { x: (index) => stops[index], count: stops.length, describe, dotKeys };
}

/** The tooltip stops in the middle of each step and says between which dates its value holds. A step answers for all of its width, because the middle of a short neighbour can be nearer. */
function stepReadout(line: RenderLine, { xDate }: Geometry): Readout {
  const steps = lineSteps(line);
  return {
    x: (index) => (xDate(steps[index].start) + xDate(steps[index].end)) / 2,
    count: steps.length,
    stopAt: (x) =>
      Math.max(
        0,
        steps.findLastIndex(({ start }) => xDate(start) <= x),
      ),
    describe: (index) => {
      const { start, end, value } = steps[index];
      const title = { text: `${dateLabel(start)} a ${dateLabel(end)}`, strong: true };
      return [title, { text: (line.precise ?? line.format)(value), ...lineSample(line) }];
    },
  };
}

/** A chart with dots is read at its dots, one with written steps at its steps, and every other one along its axis. */
export function chartReadout(parts: DrawnParts, stops: AxisStop[]): Readout {
  if (parts.dots.length) return dotReadout(parts);
  const stepped = parts.lines.find((line) => line.key === parts.options.annotations?.stepValues?.line);
  return stepped && lineSteps(stepped).length ? stepReadout(stepped, parts.frame) : axisReadout(parts, stops);
}
