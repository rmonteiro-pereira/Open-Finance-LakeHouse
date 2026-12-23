import type { ChartLine } from "./chart-settings";
import type { SwatchLine } from "./line-swatch";

export type LineStyle = { swatch: SwatchLine; line: Pick<ChartLine, "color" | "dash" | "width"> };

/** The width of the line that a chart is about, and of the lines it is compared with. */
export const MAIN_LINE_WIDTH = 2.8;
export const COMPARED_LINE_WIDTH = 2;

const COLOURS = ["--d-c1", "--d-c2", "--d-c3", "--d-c4", "--d-c5"] as const;
const DASHES = ["", "8 4", "2 4", "10 3 2 3", "5 3 2 3 2 3"];

/** The colour and the dash of a line of a rate page by its place, so that two lines never differ by colour alone. */
export function rateLineStyle(place: number, width: number): LineStyle {
  const index = place % COLOURS.length;
  const colour = COLOURS[index];
  const dash = DASHES[index];
  return { swatch: { color: colour, dash, width }, line: { color: `var(${colour})`, dash, width } };
}
