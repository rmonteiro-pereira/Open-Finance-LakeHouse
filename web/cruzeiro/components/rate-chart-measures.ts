import type { ChartMargins, ChartMeasures, SpacedDates } from "./chart-settings";

/** The dates under the charts of the rate pages: as many as fit, with the last one inside the drawing. */
export const RATE_DATE_AXIS: SpacedDates = { kind: "spaced", size: 10, below: 22, spacing: 62, endSpace: 28 };

/** How every chart of the interest rate pages is read, as in their approved pages. The charts of the other pages keep the way they had. */
export const RATE_CHART_READING: Pick<ChartMeasures, "tooltipAtTop" | "pointerLineUnder" | "keepsScale"> = { tooltipAtTop: true, pointerLineUnder: true, keepsScale: true };

/** The scale, grid and value texts that the charts of the rate pages have in common, with the height and margins of one of them. */
export function rateChartMeasures(height: number, margins: ChartMargins): ChartMeasures {
  return { height, margins, ...RATE_CHART_READING, scale: "snug", gridColor: "var(--d-border)", valueText: { size: 10, gap: 9 } };
}
