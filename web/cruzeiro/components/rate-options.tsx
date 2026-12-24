"use client";

import { field as readField } from "../domain/query";
import { RateText } from "./rate-text";
import { useUrlField } from "./url-controls";

/** One option of a row of buttons: address value, visible text and, for a short text, the name a screen reader says. */
export type RateOption<Value extends string = string> = readonly [value: Value, text: string, spokenName?: string];

type RateOptionsProps<Value extends string> = {
  field: string;
  label: string;
  value: Value;
  options: readonly RateOption<Value>[];
  /**
   * What the address says for an option, when it also carries another choice of the page. Without it an option is written as it is.
   * The options keep their own values, because a button whose value changed would be made again and lose the keyboard focus.
   */
  addressOf?: (value: Value) => string;
  id?: string;
  /** Fields of the address that belong to the option on screen, and go back to their defaults with another one. */
  clears?: readonly string[];
};

function sameValue(value: string): string {
  return value;
}

/** Select one option in the URL from a row of buttons that are all visible. Its style exists only inside `RateScreen`. */
export function RateOptions<Value extends string>({ field, label, value, options, addressOf = sameValue, id, clears }: RateOptionsProps<Value>) {
  const update = useUrlField();
  function choose(next: Value) {
    // Compared with the last request, so that a quick click back to the option on screen still counts.
    const address = addressOf(next);
    update(field, (requested) => (readField(requested, field, addressOf(value)) === address ? null : address), clears);
  }
  return (
    <div className="options" id={id} role="group" aria-label={label}>
      {options.map(([key, text, spokenName]) => (
        <button type="button" key={key} aria-pressed={key === value} aria-label={spokenName} onClick={() => choose(key)}>
          <RateText>{text}</RateText>
        </button>
      ))}
    </div>
  );
}
