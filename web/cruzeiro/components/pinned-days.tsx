"use client";

import type { ReactNode } from "react";
import { COMPARISON_LIMIT_REASONS, listWith, listWithout, MAX_COMPARED_DAYS } from "../domain/rate-page-query";
import { useUrlField } from "./url-controls";

/** A page has a single button to pin a day, and the buttons that unpin one give the focus back to it. */
const PIN_DAY_BUTTON_ID = "pin-day";

/** Keeps the day on screen in the comparison while the reader moves to other days. It stays reachable when it has nothing to do, so that pinning a day does not drop the keyboard focus. */
export function PinDayButton({ day, pinned, comparedCount }: { day: string; pinned: string[]; comparedCount: number }) {
  const update = useUrlField();
  const isUnavailable = comparedCount >= MAX_COMPARED_DAYS || pinned.includes(day);
  function pinDay() {
    if (!isUnavailable) update("pinned", (requested) => listWith(requested, "pinned", day, MAX_COMPARED_DAYS));
  }
  return (
    <button type="button" id={PIN_DAY_BUTTON_ID} aria-disabled={isUnavailable || undefined} data-unavailable={isUnavailable || undefined} onClick={pinDay}>
      Fixar este dia
    </button>
  );
}

/** Takes one pinned day out of the comparison. The button goes away with its day, so the focus moves to the one that pins. */
export function UnpinDayButton({ day, pressed, children }: { day: string; pressed?: boolean; children: ReactNode }) {
  const update = useUrlField();
  function unpinDay() {
    update("pinned", (requested) => listWithout(requested, "pinned", day));
    document.getElementById(PIN_DAY_BUTTON_ID)?.focus();
  }
  return (
    <button type="button" aria-pressed={pressed} onClick={unpinDay}>
      {children}
    </button>
  );
}

/** Why no other line can be added to a full chart. */
export function LineLimitNote({ counting, id }: { counting: keyof typeof COMPARISON_LIMIT_REASONS; id?: string }) {
  return (
    <span className="meta" id={id} role="status">
      {COMPARISON_LIMIT_REASONS[counting]}
    </span>
  );
}
