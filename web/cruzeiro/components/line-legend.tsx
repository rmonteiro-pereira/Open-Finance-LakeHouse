import type { ReactNode } from "react";
import { RateText, type TextWriter } from "./rate-text";

export type LegendEntry = { name: string; sample: ReactNode };

/** What each line and area of a chart is, for a chart that leaves its own legend out. */
export function LineLegend({ entries, Text = RateText }: { entries: readonly LegendEntry[]; Text?: TextWriter }) {
  return entries.map(({ name, sample }) => (
    <span key={name}>
      {sample}
      <Text>{name}</Text>
    </span>
  ));
}
