import type { ChartLine } from "./chart-settings";
import type { SwatchLine } from "./line-swatch";

type LineStyle = { swatch: SwatchLine; line: Pick<ChartLine, "color" | "dash" | "width"> };

const WIDTH = 2.8;

/** The colour and the dash of each compared bond, in order, so that two lines never differ by colour alone. */
export const BOND_LINE_STYLES: LineStyle[] = [
  { swatch: { color: "--d-c1", dash: "", width: WIDTH }, line: { color: "var(--d-c1)", dash: "", width: WIDTH } },
  { swatch: { color: "--d-c2", dash: "8 4", width: WIDTH }, line: { color: "var(--d-c2)", dash: "8 4", width: WIDTH } },
  { swatch: { color: "--d-c3", dash: "2 4", width: WIDTH }, line: { color: "var(--d-c3)", dash: "2 4", width: WIDTH } },
  { swatch: { color: "--d-c4", dash: "10 3 2 3", width: WIDTH }, line: { color: "var(--d-c4)", dash: "10 3 2 3", width: WIDTH } },
];
