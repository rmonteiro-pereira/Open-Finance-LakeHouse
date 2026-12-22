import type { ThinnedFrom } from "../domain/chart-line";
import type { Point } from "../domain/numbers";
import type { DateAxis } from "./chart-axes";

/** One rendered series, with only the observations used in this chart. */
export type ChartLine = { key: string; name: string; endLabel?: string; endLabelAtPoint?: boolean; unit: string; points: Point[]; stepped?: boolean; thinnedFrom?: ThinnedFrom };
/** A real change annotated on the history. */
export type CycleMark = { date: string; value: number; title: string; detail: string };


export type SeriesChartProps = {
  lines: ChartLine[];
  title: string;
  bars?: boolean;
  band?: boolean;
  marks?: CycleMark[];
  compact?: boolean;
  valueScale?: number;
  valueSuffix?: string;
  dateAxis?: DateAxis;
  currencyAxis?: boolean;
  trimAxisDecimals?: boolean;
  dateDomain?: [string, string];
  endLabelGap?: number;
  unavailableLabel?: string;
};

/** Everything the drawing needs, with the defaults applied. The server and the browser both read it from here, so they draw the same chart. */
export type SeriesChartSettings = Required<Omit<SeriesChartProps, "title" | "bars" | "dateDomain" | "endLabelGap">> & Pick<SeriesChartProps, "dateDomain" | "endLabelGap"> & { history: boolean };

/** History charts are taller, and their plot box reserves that height. */
export function isHistoryChart(title: string): boolean {
  return title.startsWith("Histórico");
}

export function chartSettings({
  title,
  lines,
  band = false,
  marks = [],
  compact = false,
  valueScale = 1,
  valueSuffix = "",
  dateAxis = "observations",
  currencyAxis = false,
  trimAxisDecimals = false,
  dateDomain,
  endLabelGap,
  unavailableLabel = "sem dado",
}: SeriesChartProps): SeriesChartSettings {
  const history = isHistoryChart(title);
  return { lines, history, band, marks, compact, valueScale, valueSuffix, dateAxis, currencyAxis, trimAxisDecimals, dateDomain, endLabelGap, unavailableLabel };
}
