"use client";

import { COPOM_DISTANCES, type CopomDistance } from "../domain/copom-query";
import { dateLabel, shortDateLabel } from "../domain/numbers";
import { MAX_COMPARED_DAYS } from "../domain/rate-page-query";
import { LineSwatch } from "./line-swatch";
import { LineLimitNote, PinDayButton, UnpinDayButton } from "./pinned-days";
import { RateText } from "./rate-text";
import { comparedDayStyle } from "./selic-path-chart";
import { UrlToggleChips, type ToggleChip } from "./toggle-chips";

type ComparedDaysChipsProps = {
  /** The days drawn, the chosen one first. */
  days: string[];
  /** The published day that each distance leads to. Absent before the first one. */
  distances: { distance: CopomDistance; day?: string; isOn: boolean }[];
  pinned: string[];
};

/** The days compared with the chosen one: fixed distances to turn on and off, and the days that the reader pinned. */
export function ComparedDaysChips({ days, distances, pinned }: ComparedDaysChipsProps) {
  const isFull = days.length >= MAX_COMPARED_DAYS;
  // A day that is not drawn has no line of its own yet, and shows the sample of the first one.
  const sample = (day: string | undefined) => <LineSwatch {...comparedDayStyle(Math.max(0, day === undefined ? 0 : days.indexOf(day))).swatch} />;
  const chosenDay: ToggleChip = {
    value: "chosen",
    label: shortDateLabel(days[0]),
    pressed: true,
    disabled: true,
    sample: sample(days[0]),
    spokenName: `Data principal: ${dateLabel(days[0])}`,
  };
  const chips = COPOM_DISTANCES.map(([distance, name]): ToggleChip => {
    const { day, isOn } = distances.find((item) => item.distance === distance)!;
    return { value: distance, label: `${name} · ${day ? shortDateLabel(day) : "sem dado"}`, pressed: isOn, disabled: !day || (isFull && !isOn), sample: sample(day) };
  });
  return (
    <UrlToggleChips field="compare" label="Datas" id="copom-date-controls" chips={[chosenDay, ...chips]}>
      {pinned.map((day) => (
        <UnpinDayButton key={day} day={day}>
          <RateText>{`${shortDateLabel(day)} · Tirar`}</RateText>
        </UnpinDayButton>
      ))}
      <PinDayButton day={days[0]} pinned={pinned} comparedCount={days.length} />
      {isFull && <LineLimitNote counting="days" />}
    </UrlToggleChips>
  );
}
