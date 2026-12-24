"use client";

import { meetingName, type CopomMeeting } from "../domain/copom-day";
import { COPOM_PERIOD_NAMES, type CopomPeriod } from "../domain/copom-query";
import { PERIOD_NAMES } from "../domain/rate-history";
import { NativeChoice } from "./native-choice";
import { RateOptions } from "./rate-options";
import { useMeetingChoice, useShownMeeting } from "./use-meeting-choice";

/** The meeting and the period of the history. The list does what a click on the chart or on the table does. */
export function MeetingChoice({ chosen, meetings, period }: { chosen: CopomMeeting; meetings: CopomMeeting[]; period: CopomPeriod }) {
  const choose = useMeetingChoice();
  const shown = useShownMeeting(chosen.key, meetings);
  return (
    <div className="copom-history-controls">
      <span aria-hidden="true">Reunião</span>
      <NativeChoice label="Reunião" value={shown} options={meetings.map((meeting) => [meeting.key, meetingName(meeting)])} onChange={choose} />
      <RateOptions id="copom-periods" field="period" label="Período" value={period} options={COPOM_PERIOD_NAMES.map((name) => [name, name, PERIOD_NAMES[name]] as const)} />
    </div>
  );
}
