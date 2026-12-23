import { useCallback, useEffect, useRef } from "react";
import { curveAddress } from "../domain/curve-query";
import { field } from "../domain/query";
import type { CurveName } from "../domain/rate-curve";
import { useUrlField } from "./url-controls";

/**
 * Choose a curve and one of its bonds or contracts in the address. The one that was asked for last needs no other request.
 * A chart is drawn again when its action changes, so this one stays the same and calls the newest.
 */
export function useCurveChoice(): (curve: CurveName, key: string) => void {
  const update = useUrlField();
  const newest = useRef(update);
  useEffect(() => {
    newest.current = update;
  });
  return useCallback((curve, key) => {
    const address = curveAddress(curve, key);
    newest.current("curve", (requested) => (field(requested, "curve") === address ? null : address));
  }, []);
}
