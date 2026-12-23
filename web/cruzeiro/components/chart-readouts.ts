import { dateLabel } from "../domain/numbers";
import { dotReadout, hasValue, lineSteps } from "./chart-marks";
import type { DrawnParts, Geometry, Inspector, RenderLine, TooltipText } from "./chart-rendering";

/** Where the tooltip of a chart stops, and what it says there. */
type Readout = Pick<Inspector, "x" | "count" | "describe">;

/** The tooltip stops at each date and reads every line there, and the decision of that date. */
function dateReadout({ lines, frame, options }: DrawnParts, dates: string[]): Readout {
  const { unavailableLabel = "sem dado", annotations = {} } = options;
  const readLines = lines.filter((line) => !line.hideInTooltip);
  function describe(index: number): TooltipText[] {
    const date = dates[index];
    const title = { text: dateLabel(date), strong: true };
    const values = readLines.map((line) => {
      const row = line.rows.findLast((row) => row[0] <= date);
      const value = row && hasValue(row) ? (line.precise || line.format)(row[1]) : unavailableLabel;
      return { text: line.name + ": " + value, color: line.color, dash: line.dash };
    });
    const decisions = (annotations.decisions?.marks ?? []).filter((mark) => mark.date === date).map(({ detail }) => ({ text: detail }));
    return annotations.decisions?.detailFirst ? [title, ...decisions, ...values] : [title, ...values, ...decisions];
  }
  return { x: (index) => frame.xDate(dates[index]), count: dates.length, describe };
}

/** The tooltip stops in the middle of each step and says between which dates its value holds. */
function stepReadout(line: RenderLine, { xDate }: Geometry): Readout {
  const steps = lineSteps(line);
  return {
    x: (index) => (xDate(steps[index].start) + xDate(steps[index].end)) / 2,
    count: steps.length,
    describe: (index) => {
      const { start, end, value } = steps[index];
      const title = { text: `${dateLabel(start)} a ${dateLabel(end)}`, strong: true };
      return [title, { text: (line.precise ?? line.format)(value), color: line.color, dash: line.dash }];
    },
  };
}

/** A chart with dots is read at its dots, one with written steps at its steps, and every other one at its dates. */
export function chartReadout(parts: DrawnParts, dates: string[]): Readout {
  if (parts.dots.length) return dotReadout(parts.dots);
  const stepped = parts.lines.find((line) => line.key === parts.options.annotations?.stepValues?.line);
  return stepped && lineSteps(stepped).length ? stepReadout(stepped, parts.frame) : dateReadout(parts, dates);
}
