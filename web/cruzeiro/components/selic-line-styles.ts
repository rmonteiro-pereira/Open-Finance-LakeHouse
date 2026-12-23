import type { SwatchLine } from "./line-swatch";
import { MAIN_LINE_WIDTH, type LineStyle } from "./rate-line-styles";
import type { SiteColor } from "./chart-settings";

function lineStyle({ color, dash, width }: Required<SwatchLine>): LineStyle {
  return { swatch: { color, dash, width }, line: { color: `var(${color})` as SiteColor, dash, width } };
}

/** The Selic already decided and each forecast keep one colour and one dash in every chart of the Copom page. */
export const SELIC_LINE_STYLES = {
  decided: lineStyle({ color: "--d-text", dash: "", width: 3.2 }),
  focus: lineStyle({ color: "--d-c1", dash: "10 4", width: MAIN_LINE_WIDTH }),
  di: lineStyle({ color: "--d-c2", dash: "2 4", width: MAIN_LINE_WIDTH }),
};
