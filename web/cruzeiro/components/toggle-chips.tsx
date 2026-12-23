"use client";

import type { ReactNode } from "react";
import { toggledChoice } from "../domain/rate-page-query";
import { dateLabel } from "../domain/numbers";
import { useUrlField } from "./url-controls";

/** A chip that turns one line of a chart on or off. */
export type ToggleChip = {
  value: string;
  label: string;
  pressed: boolean;
  /** The line's sample, or another mark that stands for it on the chart. */
  sample?: ReactNode;
  /** The published day the chip stands for, written after its label. */
  day?: string;
  /** Said by a screen reader in place of the label. */
  spokenName?: string;
  /** For a line without data and for a new line when the chart is full. */
  disabled?: boolean;
  /** The line always stays on the chart, so a click does nothing. */
  fixed?: boolean;
};

type ChipGroupProps = {
  /** Names the group for a screen reader. */
  label: string;
  chips: ToggleChip[];
  id?: string;
  /** Controls that share the row with the chips. */
  children?: ReactNode;
};

/** Day written with a two-digit year, as the chips show it. */
function shortDayLabel(day: string): string {
  return dateLabel(day).slice(0, 6) + day.slice(2, 4);
}

/** Chips for lines the browser already holds: the caller keeps which ones are on. */
export function ToggleChips({ label, chips, id, children, onToggle }: ChipGroupProps & { onToggle: (value: string) => void }) {
  return (
    <div className="curve-tags" id={id} role="group" aria-label={label}>
      {chips.map((chip) => (
        <button
          type="button"
          key={chip.value}
          aria-pressed={chip.pressed}
          aria-label={chip.spokenName}
          disabled={chip.disabled}
          aria-disabled={chip.fixed}
          onClick={chip.fixed ? undefined : () => onToggle(chip.value)}
        >
          {chip.sample}
          {chip.label}
          {chip.day && <time dateTime={chip.day}>{shortDayLabel(chip.day)}</time>}
        </button>
      ))}
      {children}
    </div>
  );
}

/** Chips whose lines need other data. The ones that are on live in the address, in a list field that `ratePageQuery` wrote. */
export function UrlToggleChips({ field, ...group }: ChipGroupProps & { field: string }) {
  const update = useUrlField();
  return <ToggleChips {...group} onToggle={(value) => update(field, (requested) => toggledChoice(requested, field, value))} />;
}
