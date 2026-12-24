"use client";

import { meetingName, type CopomMeeting } from "../domain/copom-day";
import { COPOM_PERIOD_NAMES, type CopomPeriod } from "../domain/copom-query";
import { PERIOD_NAMES } from "../domain/rate-history";
import { Choice } from "./choice";
import { RateOptions } from "./rate-options";
import { useMeetingChoice } from "./use-meeting-choice";

/** The meeting and the period of the history. The list does what a click on the chart or on the table does. */
export function MeetingChoice({ chosen, meetings, period }: { chosen: CopomMeeting; meetings: CopomMeeting[]; period: CopomPeriod }) {
  const choose = useMeetingChoice();
  return (
    <div className="copom-history-controls">
      <span aria-hidden="true">Reunião</span>
      <Choice label="Reunião" value={chosen.key} options={meetings.map((meeting) => [meeting.key, meetingName(meeting)])} onChange={choose} triggerText={meetingName(chosen)} nativeFace />
      <RateOptions id="copom-periods" field="period" label="Período" value={period} options={COPOM_PERIOD_NAMES.map((name) => [name, name, PERIOD_NAMES[name]] as const)} />
    </div>
  );
}
