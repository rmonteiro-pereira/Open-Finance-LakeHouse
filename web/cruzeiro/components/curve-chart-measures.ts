import type { ChartMargins, ChartMeasures, SpacedDates } from "./chart-settings";
import { RATE_CHART_READING } from "./rate-chart-measures";

/** The dates under a chart of the curve page: as many as fit, with the last one inside the drawing. `below` leaves room for what stands between them and the plot. */
export function curveDateAxis(below: number): SpacedDates {
  return { kind: "spaced", size: 11, below, spacing: 65, endSpace: 25 };
}

/** The scale, grid and value texts that the charts of the curve page have in common. */
export function curveChartMeasures(height: number, margins: ChartMargins): ChartMeasures {
  return { height, margins, pointerTop: 15, ...RATE_CHART_READING, scale: "snug", gridColor: "var(--d-grid)", valueText: { size: 11, gap: 7 } };
}
