import { useCallback, useEffect, useRef } from "react";
import { field } from "../domain/query";
import { useUrlField } from "./url-controls";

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
