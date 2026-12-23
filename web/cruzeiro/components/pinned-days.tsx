"use client";

import type { ReactNode } from "react";
import { MAX_COMPARED_DAYS, toggledChoices } from "../domain/rate-page-query";
import { useUrlField } from "./url-controls";

const LIMIT_REASONS = {
  linhas: "Máximo de cinco linhas. Tire uma data para acrescentar outra.",
  datas: "Máximo de cinco datas. Tire uma para acrescentar outra.",
  titulos: "Máximo de quatro títulos. Tire um para acrescentar outro.",
};

/** Keeps the day on screen in the comparison while the reader moves to other days. */
export function PinDayButton({ day, pinned, comparedCount, id }: { day: string; pinned: string[]; comparedCount: number; id?: string }) {
  const update = useUrlField();
  const isUnavailable = comparedCount >= MAX_COMPARED_DAYS || pinned.includes(day);
  return (
    <button type="button" id={id} disabled={isUnavailable} onClick={() => update("pinned", [...pinned, day].join(","))}>
      Fixar este dia
    </button>
  );
}

/** Takes one pinned day out of the comparison. */
export function UnpinDayButton({ day, pinned, pressed, children }: { day: string; pinned: string[]; pressed?: boolean; children: ReactNode }) {
  const update = useUrlField();
  return (
    <button type="button" aria-pressed={pressed} onClick={() => update("pinned", toggledChoices(pinned, day).join(","))}>
      {children}
    </button>
  );
}

/** Why no other line can be added to a full chart. */
export function LineLimitNote({ of, id }: { of: keyof typeof LIMIT_REASONS; id?: string }) {
  return (
    <span className="meta" id={id} role="status">
      {LIMIT_REASONS[of]}
    </span>
  );
}
