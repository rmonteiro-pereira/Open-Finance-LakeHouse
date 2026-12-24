"use client";

import { useMemo } from "react";
import { FORECAST_NAMES, type ForecastKind } from "../domain/copom-query";
import { dateLabel, shortDateLabel, type Point } from "../domain/numbers";
import { TODAY, type DayPath, type ManyPaths, type PathPlace } from "../domain/selic-path";
import { Chart } from "./chart";
import type { ChartAnnotations, ChartLine, ChartMeasures, EndLabelSettings, NamedPositions } from "./chart-settings";
import { RATE_CHART_READING } from "./rate-chart-measures";
import { MAIN_LINE_WIDTH, rateLineStyle, type LineStyle } from "./rate-line-styles";
import { SELIC_LINE_STYLES } from "./selic-line-styles";

/** What the reader can turn on and off on the chart of one day. */
export const PATH_PARTS = ["decided", "focus", "band", "di"] as const;
export type PathPart = (typeof PATH_PARTS)[number];

/** The height where the cards of the row stand one above the other. */
export const STACKED_PATH_PLOT = 440;
/** The DI covers few meetings, so its comparison between days needs less height. */
const COMPARED_DI_HEIGHT = 380;
const PHONE_MEASURES = { margins: { right: 96 } };

function pathMeasures(height: number, stackedHeight: number): ChartMeasures {
  return {
    height,
    mediumHeight: stackedHeight,
    margins: { top: 30, right: 120, bottom: 66, left: 42 },
    ...RATE_CHART_READING,
    scale: "halfPoint",
    gridColor: "var(--d-border)",
    valueText: { size: 10, gap: 7 },
    lastLineOnTop: true,
  };
}

function meetingAxis(positions: PathPlace[]): NamedPositions {
  return { kind: "positions", positions, size: 9, below: 21, spacing: 46, phoneSpacing: 48 };
}

function steppedLine(key: string, name: string, points: Point[], { line }: LineStyle): ChartLine {
  return { key, name, unit: "percent", points, stepped: true, ...line, sharp: true, hideEndDot: true };
}

type PathChartProps = {
  lines: ChartLine[];
  places: PathPlace[];
  annotations: ChartAnnotations;
  height: number;
  stackedHeight?: number;
  onChooseMeeting: (key: string) => void;
};

function PathChart({ lines, places, annotations, height, stackedHeight = STACKED_PATH_PLOT, onChooseMeeting }: PathChartProps) {
  const measures = useMemo(() => pathMeasures(height, stackedHeight), [height, stackedHeight]);
  const phoneMeasures = useMemo(() => ({ ...PHONE_MEASURES, height: stackedHeight }), [stackedHeight]);
  const axis = useMemo(() => meetingAxis(places), [places]);
  return (
    <Chart
      title="Selic em degraus, por reunião; taxas em porcentagem ao ano"
      lines={lines}
      annotations={annotations}
      measures={measures}
      phoneMeasures={phoneMeasures}
      dateAxis={axis}
      legend={false}
      minusSign
      onChoosePosition={onChooseMeeting}
    />
  );
}

type ChosenMeetingProps = { height: number; chosenMeeting: string; onChooseMeeting: (key: string) => void };

/** The decided Selic up to the chosen day, and what Focus and DI expected on it. */
export function DayPathChart({ path, parts, chosenMeeting, ...chart }: { path: DayPath; parts: PathPart[] } & ChosenMeetingProps) {
  const drawing = useMemo(() => {
    const isOn = (part: PathPart) => parts.includes(part);
    const pastPlaces = isOn("decided") ? path.pastPlaces : [];
    const forecasts = (["focus", "di"] as const).filter(isOn).map((kind) => steppedLine(kind, FORECAST_NAMES[kind], path[kind], SELIC_LINE_STYLES[kind]));
    const decided = { ...steppedLine("decided", "Selic decidida", path.decided, SELIC_LINE_STYLES.decided), endLabel: "Decidida", hideInTooltip: true };
    const annotations: ChartAnnotations = {
      endLabels: { placement: "atEnds" },
      dayMark: { date: TODAY, text: dateLabel(path.day), overLines: true },
      chosenPosition: chosenMeeting,
      nameMissingValues: true,
      ...(isOn("band") && { valueRange: { points: path.range, stepped: true } }),
    };
    return { lines: isOn("decided") ? [...forecasts, decided] : forecasts, places: [...pastPlaces, { key: TODAY }, ...path.meetingPlaces], annotations };
  }, [path, parts, chosenMeeting]);
  return <PathChart {...drawing} {...chart} />;
}

/** The colour and the dash of each day by its place. Every line is as wide as the first, because none is the subject alone. */
export function comparedDayStyle(place: number): LineStyle {
  return rateLineStyle(place, MAIN_LINE_WIDTH);
}

/** Focus names its lines in a column with a sample of each, because they often end together. The DI ties each name to the end of its line. */
const COMPARED_LABELS: Record<ForecastKind, EndLabelSettings> = { focus: { placement: "column", keys: true }, di: { placement: "column" } };

/** One forecast as it was on several days. */
export function ManyPathsChart({ paths, kind, chosenMeeting, height, onChooseMeeting }: { paths: ManyPaths; kind: ForecastKind } & ChosenMeetingProps) {
  const drawing = useMemo(() => {
    const lines = paths.lines.map(({ day, points }, place) => {
      const date = shortDateLabel(day);
      // Only the tooltip has room to say it on every line. Beside the plot the chip above it already does.
      const name = kind === "di" ? `${date} · ${FORECAST_NAMES.di}` : date;
      return { ...steppedLine(day, name, points, comparedDayStyle(place)), endLabel: date };
    });
    const annotations: ChartAnnotations = {
      endLabels: COMPARED_LABELS[kind],
      dayMark: { date: TODAY, text: dateLabel(paths.day), overLines: true },
      chosenPosition: chosenMeeting,
      nameMissingValues: true,
    };
    return { lines, places: [{ key: TODAY }, ...paths.meetingPlaces], annotations };
  }, [paths, kind, chosenMeeting]);
  const isDi = kind === "di";
  return <PathChart {...drawing} height={isDi ? COMPARED_DI_HEIGHT : height} stackedHeight={isDi ? COMPARED_DI_HEIGHT : STACKED_PATH_PLOT} onChooseMeeting={onChooseMeeting} />;
}
