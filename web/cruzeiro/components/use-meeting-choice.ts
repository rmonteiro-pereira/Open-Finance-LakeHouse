import { useCallback, useContext, useEffect, useRef } from "react";
import { field } from "../domain/query";
import type { CopomMeeting } from "../domain/copom-day";
import { AskedQuery, useUrlField } from "./url-controls";

/**
 * Choose the meeting whose history the page shows. The one that was asked for last needs no other request.
 * A chart is drawn again when its action changes, so this one stays the same and calls the newest.
 */
export function useMeetingChoice(): (key: string) => void {
  const update = useUrlField();
  const newest = useRef(update);
  useEffect(() => {
    newest.current = update;
  });
  return useCallback((key) => newest.current("meeting", (requested) => (field(requested, "meeting") === key ? null : key)), []);
}

/**
 * The meeting that a list shows. While the page loads it is the one asked for last, with any control, so that the arrow keys go on from it.
 * A meeting that is not in the list may only exist on the day that is coming, and the one on screen stays.
 */
export function useShownMeeting(onScreen: string, meetings: CopomMeeting[]): string {
  const asked = field(useContext(AskedQuery) ?? {}, "meeting");
  return meetings.some(({ key }) => key === asked) ? asked : onScreen;
}
