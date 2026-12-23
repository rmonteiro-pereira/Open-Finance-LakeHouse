"use client";

import { field as readField } from "../domain/query";
import { useUrlField } from "./url-controls";

/** One option of a row of buttons: address value, visible text and, for a short text, the name a screen reader says. */
export type RateOption = readonly [value: string, text: string, spokenName?: string];

type RateOptionsProps = {
  field: string;
  label: string;
  value: string;
  options: readonly RateOption[];
  id?: string;
  /** Fields of the address that belong to the option on screen, and go back to their defaults with another one. */
  clears?: readonly string[];
};

/** Select one option in the URL from a row of buttons that are all visible. Its style exists only inside `RateScreen`. */
export function RateOptions({ field, label, value, options, id, clears }: RateOptionsProps) {
  const update = useUrlField();
  function choose(next: string) {
    // Compared with the last request, so that a quick click back to the option on screen still counts.
    update(field, (requested) => (readField(requested, field, value) === next ? null : next), clears);
  }
  return (
    <div className="options" id={id} role="group" aria-label={label}>
      {options.map(([key, text, spokenName]) => (
        <button type="button" key={key} aria-pressed={key === value} aria-label={spokenName} onClick={() => choose(key)}>
          {text}
        </button>
      ))}
    </div>
  );
}
