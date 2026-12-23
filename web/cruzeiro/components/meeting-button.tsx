"use client";

import type { ReactNode } from "react";
import { useMeetingChoice } from "./use-meeting-choice";

/** Chooses the meeting whose history the page shows, as a click on the chart does. */
export function MeetingButton({ meeting, isChosen, children }: { meeting: string; isChosen: boolean; children: ReactNode }) {
  const choose = useMeetingChoice();
  return (
    <button type="button" aria-pressed={isChosen} onClick={() => choose(meeting)}>
      {children}
    </button>
  );
}
