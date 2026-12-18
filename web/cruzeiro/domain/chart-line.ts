import type { ChartLine } from "../components/chart";
import type { DisplaySeries } from "./series";
import { periodPoints, type Period } from "./numbers";

/** One series as the chart draws it: the observations inside the period, with the Selic target drawn as steps. */
export function chartLine(item: DisplaySeries, period: Period): ChartLine {
  return {
    key: item.key,
    name: item.label,
    unit: item.unit,
    // The cutoff date is worked out once for the whole line; working it out per point made a series page spend most of its time on dates.
    points: periodPoints(item.points, period),
    stepped: item.key === "selic_meta",
  };
}
