import { dateLabel } from "../domain/numbers";
import { dotReadout, hasValue } from "./chart-marks";
import type { DrawnParts, Inspector, TooltipText } from "./chart-rendering";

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

/** A chart with dots is read at its dots, and every other one at its dates. */
export function chartReadout(parts: DrawnParts, dates: string[]): Readout {
  return parts.dots.length ? dotReadout(parts.dots) : dateReadout(parts, dates);
}
