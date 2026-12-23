"use client";

import type { ReactNode } from "react";
import { dateLabel, shortDateLabel } from "../domain/numbers";
import { MAX_COMPARED_DAYS } from "../domain/rate-page-query";
import { COMPARISON_DISTANCES, type ComparisonDistance } from "../domain/treasury-changes";
import { LineSwatch } from "./line-swatch";
import { UnpinDayButton } from "./pinned-days";
import { COMPARED_LINE_WIDTH, MAIN_LINE_WIDTH, rateLineStyle } from "./rate-line-styles";
import { UrlToggleChips, type ToggleChip } from "./toggle-chips";

/** A distance and the published day it leads to, which is absent before the first day of the source. */
export type ComparedDistance = { distance: ComparisonDistance; day?: string; isOn: boolean };

/** The place of each day in the drawing decides its colour and dash. The chosen day is first, and wider. */
export function dayLineStyle(place: number) {
  return rateLineStyle(place, place === 0 ? MAIN_LINE_WIDTH : COMPARED_LINE_WIDTH);
}

/** The colours that the distances have while they are off, which are those of the opening comparison. */
const PLACES_WHILE_OFF: Record<ComparisonDistance, number> = { "30": 1, "365": 2, "1": 3, "7": 4 };

type CurveDateControlsProps = {
  /** The days drawn, the chosen one first. */
  days: string[];
  distances: ComparedDistance[];
  pinned: string[];
  className?: string;
  children?: ReactNode;
};

/** The days compared with the chosen one: fixed distances to turn on and off, and the days that the reader pinned. */
export function CurveDateControls({ days, distances, pinned, className = "" }: CurveDateControlsProps) {
  const isFull = days.length >= MAX_COMPARED_DAYS;
  function swatch(day: string | undefined, placeWhileOff: number) {
    const place = day === undefined ? -1 : days.indexOf(day);
    return <LineSwatch {...(place < 0 ? rateLineStyle(placeWhileOff, COMPARED_LINE_WIDTH) : dayLineStyle(place)).swatch} />;
  }
  const chosenDay: ToggleChip = {
    value: "chosen",
    label: shortDateLabel(days[0]),
    pressed: true,
    fixed: true,
    sample: swatch(days[0], 0),
    spokenName: `Data principal: ${dateLabel(days[0])}`,
  };
  const chips = distances.map(({ distance, day, isOn }): ToggleChip => {
    const label = COMPARISON_DISTANCES.find(([value]) => value === distance)![1];
    return { value: distance, label, day, pressed: isOn, disabled: isFull && !isOn, sample: swatch(day, PLACES_WHILE_OFF[distance]) };
  });
  return (
    <div className={`control comparison-controls ${className}`.trim()}>
      <UrlToggleChips field="compare" label="Datas" chips={[chosenDay, ...chips]} />
      {pinned.map((day) => (
        <UnpinDayButton key={day} day={day} pressed>
          {swatch(day, MAX_COMPARED_DAYS - 1)}
          Fixada · Tirar
          <time dateTime={day}>{shortDateLabel(day)}</time>
        </UnpinDayButton>
      ))}
    </div>
  );
}
