import type { ThinnedFrom } from "../domain/chart-line";
import type { Point } from "../domain/numbers";
import type { DateAxis } from "./chart-axes";
import type { SharedMarker } from "./chart-shared-marker";

/** A colour of the site, by its CSS variable, so a chart follows the theme. */
export type SiteColor = `var(--d-${string})`;

/** A dot on a line, or on its own when the line hides its stroke. The tooltip of a chart with dots stops only at them. */
export type ChartDot = {
  /** Unique in the chart. */
  key: string;
  date: string;
  value: number;
  name: string;
  /** Hollow dots set a second group apart without relying on colour. */
  hollow?: boolean;
  /** An earlier value, joined to the dot by a stem that ends in a tick. */
  earlier?: number;
  /** Drawn as large as the chosen dot: the same choice on another line of the chart. */
  echoesChoice?: boolean;
  /** What the tooltip says about the dot, one text per line, in place of its name and value. The stem shows the earlier value; add it here when the tooltip should say it too. */
  details?: string[];
};

/** Receives the key of the dot that a person chose. */
export type ChooseDot = (key: string) => void;

/** Receives the key of the dot that a person reads, or null when nobody reads one any more. */
export type PointDot = (key: string | null) => void;

/** Receives the key of the place on the axis that a person chose. */
export type ChoosePosition = (key: string) => void;

/** What a person can do with a chart besides reading it. */
export type ChartInteractions = {
  onChooseDot?: ChooseDot;
  /** Told by pointer and keyboard, so that the page can light what belongs to the dot. Dots at one place count as the first of them. */
  onPointDot?: PointDot;
  onChoosePosition?: ChoosePosition;
  /** Shows the date under the pointer in every chart that has the same shared marker. Only charts read along their dates take part. */
  sharedMarker?: SharedMarker;
};

/** How a line looks. What is left out keeps the look every chart has. */
export type LineLook = {
  color?: SiteColor;
  /** An SVG dash pattern, such as "8 4". */
  dash?: string;
  width?: number;
  hideStroke?: boolean;
  /** A line ends in an automatic dot, unless it has a dot of its own there or this hides it. */
  hideEndDot?: boolean;
  /** Square ends and corners. Lines are rounded without this. */
  sharp?: boolean;
  /** Decimal places of the values in words. Basis points are always whole and ignore it. */
  valueDigits?: number;
  /** Leave the line out of the tooltip. */
  hideInTooltip?: boolean;
  dots?: ChartDot[];
  dotRadius?: number;
};

/** One rendered series, with only the observations used in this chart. A value that is not a number leaves a gap in the line, except in a `band` chart, which needs every value. */
export type ChartLine = LineLook & { key: string; name: string; endLabel?: string; endLabelAtPoint?: boolean; unit: string; points: Point[]; stepped?: boolean; thinnedFrom?: ThinnedFrom };
/** A real change annotated on the history. */
export type CycleMark = { date: string; value: number; title: string; detail: string };

/**
 * Where the names of the lines go.
 * "column" lists them right of the plot, in the order of the values. "atEnds" keeps each beside the end of its line.
 * "columnAboveBelow" is a column too, but each name stands above the height of its line end, and the lowest one under it.
 * "aboveBelow" puts them inside the plot, over the line ends and under the lowest one. "chosenDot" names only the chosen dot. "none" leaves them out.
 *
 * Without a placement, charts of up to four lines keep the names at the right margin, and narrow plots drop them.
 * Only those default names use `endLabelGap` and `endLabelAtPoint`. Every placement here ignores both.
 */
export type EndLabelPlacement = "column" | "columnAboveBelow" | "atEnds" | "aboveBelow" | "chosenDot" | "none";

/** `gutter` is the space right of the plot, unless `measures.margins.right` sets it. `keys` draws a sample of the line beside its name instead of a connector. */
export type EndLabelSettings = { placement: EndLabelPlacement; gutter?: number; keys?: boolean };

/** A decision on the Selic target. `change` is in basis points, and `detail` is what the tooltip says on that date. */
export type DecisionMark = { date: string; change: number; detail: string };

/**
 * Decisions marked at the foot of the chart, `below` pixels under the plot. The bottom margin has to leave room for them.
 * Marks near each other show only a sign: ▲ for a rise, ▼ for a cut and – for no change. `DecisionKey`, right after the chart, explains the text that is shown.
 */
export type DecisionSettings = {
  marks: DecisionMark[];
  below: number;
  /** The tooltip says the decision before the values, and not after them. */
  detailFirst?: boolean;
};

/**
 * Write the values of one stepped line on its steps, where they fit and no level part of another line runs through them. `line` and `reference` are keys of lines.
 * A value lower than the `reference` line is written under its step, and every other one over it.
 * The tooltip of the chart then stops once per step and reads only that line, so it still has the values that did not fit.
 */
export type StepValues = { line: string; reference?: string };

/** The lowest and the highest answer to one question on one date. NaN in either of them leaves a gap. */
export type RangePoint = readonly [date: string, low: number, high: number];

/**
 * A flat area from the lowest to the highest value, under the lines and without a text of its own.
 * It has its own values, unlike the gradient of a `band` chart, which fills the space between two lines.
 * With `stepped`, both edges keep their values until the next date and change there together.
 */
export type ValueRange = { points: RangePoint[]; stepped?: boolean };

/**
 * What the tooltip of a chart of dates reads at each date, in place of the lines of the chart, so that two charts can say the same.
 * A date without a point reads as unavailable. An entry without a colour has no sample of a line.
 */
export type TooltipLine = Pick<LineLook, "color" | "dash" | "width" | "valueDigits"> & {
  name: string;
  unit: string;
  points: Point[];
  /** Said right after the value of a date, such as the contracts traded on it. A date without a value has no note. */
  noteAt?: (date: string) => string;
};

/** Optional marks. A chart without them is drawn exactly as before they existed. */
export type ChartAnnotations = {
  endLabels?: EndLabelSettings;
  /** A dashed vertical line at one day, with its text above the plot. It is under the lines unless `overLines` is set. */
  dayMark?: { date: string; text: string; overLines?: boolean };
  /** Paint the area between zero and the first line where the line is below zero. It is for a line in basis points, and counts whole points as the texts do. */
  shadeBelowZero?: boolean;
  /** Least distance in pixels between dots, for dots that share a date or nearly do. */
  dotSpacing?: number;
  chosenDot?: string;
  /** The key of the chosen place of an axis with named positions. It is told to people who hear the chart, and the page shows it. */
  chosenPosition?: string;
  decisions?: DecisionSettings;
  /** Decisions that the tooltip says before the values, for a chart that does not mark them because the one beside it does. */
  toldDecisions?: DecisionMark[];
  stepValues?: StepValues;
  valueRange?: ValueRange;
  tooltipLines?: TooltipLine[];
  /**
   * The tooltip names every line at each stop, and says that the value is unavailable where a line has none.
   * Without it, a chart with dots reads only its dots, and a line without any value is left out.
   */
  nameMissingValues?: boolean;
};

/**
 * How the values set the scale.
 * "snug" has about five steps and ends at the values, or at the next step when a value is between two. "halfPoint" uses steps of half a point, or of one point when the values are far apart.
 *
 * A named scale ignores the options of the padded scale that every other chart has. One of them is the start at zero of a chart led by `selic_meta`.
 */
export type ValueScale = "snug" | "halfPoint";

/** The text under a plot. `below` is its distance to the plot, and `spacing` the least distance between two of its names. Names that do not fit are left out. */
type AxisText = {
  size: number;
  below: number;
  spacing: number;
  /** Replaces `spacing` in a phone window. */
  phoneSpacing?: number;
  /** A name this near the right end of the plot is written to its left. Without it every name is centred. */
  endSpace?: number;
};

/** As many dates of the chart as fit. `monthly` writes only the first date of each month. */
export type SpacedDates = AxisText & { kind: "spaced"; monthly?: boolean };

/** One place on an axis without dates, such as a Copom meeting. A place without a `name` only holds values of the lines: the tooltip does not stop there and nobody can choose it. */
export type AxisPosition = { key: string; name?: string; axisText?: string };

/**
 * Places at equal distances, in this order. The points of the lines, the range and the day mark give the `key` of a place where they would give a date.
 * A place without a point has no value: the line has a gap there and the tooltip says so. Dots, decisions and cycle marks need real dates, and a chart with both is an error.
 */
export type NamedPositions = AxisText & { kind: "positions"; positions: AxisPosition[] };

/** The space between the plot and each side of the drawing. */
export type ChartMargins = {
  top?: number;
  /** It wins over the gutter of the end labels. Names that need more room still get it. */
  right?: number;
  /** An axis of years adds height for each further row of dates. */
  bottom?: number;
  left?: number;
};

/** Sizes in pixels and the scale of one chart. What is left out keeps the measure every chart has. */
export type ChartMeasures = {
  height?: number;
  /** Replaces the height in a medium window, from 600 to 1100 px wide. Every other measure is that of a wide window there. */
  mediumHeight?: number;
  margins?: ChartMargins;
  /** Where the line under the pointer starts. */
  pointerTop?: number;
  /** Keep the tooltip at the top of the drawing and beside the line under the pointer, clear of the texts under the plot. The style sheet places it without this. */
  tooltipAtTop?: boolean;
  /** Draw the line under the pointer first, so that the curves and the dots lie over it. It covers them without this. */
  pointerLineUnder?: boolean;
  /**
   * Keep one unit of the drawing as one pixel. Without this the drawing shrinks with its plot, and a plot of 626.5 px,
   * whose drawing is 627 px wide, would show everything at its right end half a pixel too far to the left.
   */
  keepsScale?: boolean;
  scale?: ValueScale;
  /** Values the scale has to reach besides those of the lines. */
  scaleValues?: number[];
  gridColor?: SiteColor;
  /** `gap` is the distance between the numbers and the plot. */
  valueText?: { size: number; gap: number };
  /** Paint the lines in their order, so that the last one covers the others. The first one is on top without this. */
  lastLineOnTop?: boolean;
};

type PhoneMeasures = Omit<ChartMeasures, "mediumHeight">;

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
  /** Write negative numbers with the minus sign instead of a hyphen, on the axis and in the values. Basis points always have it. */
  minusSign?: boolean;
  annotations?: ChartAnnotations;
  measures?: ChartMeasures;
  /** The measures that change in a phone window. Each margin is replaced on its own. */
  phoneMeasures?: PhoneMeasures;
};

type OptionalSetting = "dateDomain" | "endLabelGap" | "annotations" | "measures" | "phoneMeasures";

/** Everything the drawing needs, with the defaults applied. The server and the browser both read it from here, so they draw the same chart. */
export type SeriesChartSettings = Required<Omit<SeriesChartProps, "title" | "bars" | OptionalSetting>> & Pick<SeriesChartProps, OptionalSetting> & { history: boolean };

/** The changes between two days, drawn as bars under the chart that shows the days. */
export type ChangeBarsSettings = {
  /** Changes in basis points, in order of date. */
  changes: Point[];
  /** The first and last date of the chart above. */
  dateDomain: [string, string];
  /**
   * The measures of the chart above. Its left and right margins put each bar under its date.
   * That holds while the chart above keeps its right margin, which grows for end names that need more room, and does not use the axis of years, which reaches past its dates.
   */
  measures?: ChartMeasures;
  phoneMeasures?: PhoneMeasures;
  title: string;
  /** What the changes are measured against. */
  subtitle: string;
};

/** The changes are never drawn lower than this. */
export const CHANGE_BARS_HEIGHT = 210;

/** The first line leads and the others stay neutral, unless a line brings its own colour. */
export function lineColor({ color }: LineLook, index: number): SiteColor {
  return color ?? (index === 0 ? "var(--d-c1)" : "var(--d-neutral)");
}

/** History charts are taller, and their plot box reserves that height. */
export function isHistoryChart(title: string): boolean {
  return title.startsWith("Histórico");
}

type WindowSettings = { history: boolean } & Pick<SeriesChartProps, "compact" | "measures" | "phoneMeasures">;

/** A phone window is under 600 px wide, and a wide one over 1100 px. */
export type WindowKind = "phone" | "medium" | "wide";

/** The measures of one kind of window. A phone margin replaces only its own side. The page reserves the height given here, and the chart is drawn with it. */
export function windowMeasures({ history, compact, measures = {}, phoneMeasures }: WindowSettings, kind: WindowKind): PhoneMeasures & { height: number } {
  const { mediumHeight, ...wideMeasures } = measures;
  let height = compact ? 150 : 230;
  if (history) height = kind === "phone" ? 300 : 380;
  if (kind === "phone") return { height, ...wideMeasures, ...phoneMeasures, margins: { ...measures.margins, ...phoneMeasures?.margins } };
  const chosen = { height, ...wideMeasures };
  return kind === "medium" && mediumHeight !== undefined ? { ...chosen, height: mediumHeight } : chosen;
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
  unavailableLabel = "sem dado",
  minusSign = false,
  dateDomain,
  endLabelGap,
  annotations,
  measures,
  phoneMeasures,
}: SeriesChartProps): SeriesChartSettings {
  const history = isHistoryChart(title);
  return {
    lines,
    history,
    band,
    marks,
    compact,
    valueScale,
    valueSuffix,
    dateAxis,
    currencyAxis,
    trimAxisDecimals,
    unavailableLabel,
    minusSign,
    dateDomain,
    endLabelGap,
    annotations,
    measures,
    phoneMeasures,
  };
}
