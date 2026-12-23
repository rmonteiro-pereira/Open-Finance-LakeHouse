"use client";

import type { ReactNode } from "react";
import { COMPARISON_LIMIT_REASONS, listWith, listWithout, MAX_COMPARED_DAYS } from "../domain/rate-page-query";
import { useUrlField } from "./url-controls";

/** Keeps the day on screen in the comparison while the reader moves to other days. */
export function PinDayButton({ day, pinned, comparedCount, id }: { day: string; pinned: string[]; comparedCount: number; id?: string }) {
  const update = useUrlField();
  const isUnavailable = comparedCount >= MAX_COMPARED_DAYS || pinned.includes(day);
  return (
    <button type="button" id={id} disabled={isUnavailable} onClick={() => update("pinned", (requested) => listWith(requested, "pinned", day, MAX_COMPARED_DAYS))}>
      Fixar este dia
    </button>
  );
}

/** Takes one pinned day out of the comparison. */
export function UnpinDayButton({ day, pressed, children }: { day: string; pressed?: boolean; children: ReactNode }) {
  const update = useUrlField();
  return (
    <button type="button" aria-pressed={pressed} onClick={() => update("pinned", (requested) => listWithout(requested, "pinned", day))}>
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
