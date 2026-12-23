"use client";

import { SLOPES, type SlopeName } from "../domain/curve-slope";
import { field } from "../domain/query";
import { useUrlField } from "./url-controls";

/** Chooses the part of the curve whose history is shown. */
export function SlopeChoice({ name, isChosen }: { name: SlopeName; isChosen: boolean }) {
  const update = useUrlField();
  return (
    <button type="button" aria-pressed={isChosen} onClick={() => update("slope", (requested) => (field(requested, "slope") === name ? null : name))}>
      {SLOPES[name].title}
    </button>
  );
}
