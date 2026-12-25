"use client";

import { useState, type ReactNode } from "react";
import { CURVE_NAMES, decodeCurvePoints, type EncodedCurvePoint, type CurveName } from "../domain/rate-curve";
import { CurveCard } from "./curve-card";
import { CurveDays, CurveDaysChanges, type CurveOnDays } from "./curve-days";
import { CurveDaysTable } from "./curve-days-table";
import { ThreeCurves, ThreeCurvesExplanation, type CurvesOfDay } from "./three-curves";
import { useCurveChoice } from "./use-curve-choice";

/** What the main part of the page shows: three curves of one day, one curve on several days, or no chart at all. */
export type MarketView =
  | { view: "three"; curves: Omit<CurvesOfDay, "points"> & { points: Record<CurveName, EncodedCurvePoint[]> }; table: ReactNode }
  | { view: "many"; onDays: Omit<CurveOnDays, "lines"> & { lines: { day: string; points: EncodedCurvePoint[] }[] } }
  /** `reason` says why, and is absent when the text at the top of the page already does. */
  | { view: "none"; reason?: ReactNode };

/** The main chart with its table. The card is the same in every view, so that the controls inside it stay in use when the view changes. */
export function CurveMarket({ shown, narrowControls }: { shown: MarketView; narrowControls: ReactNode }) {
  // Both choices belong to the browser alone, and last while the reader moves between the views and the days.
  const [wantedCurves, setWantedCurves] = useState<CurveName[]>([...CURVE_NAMES]);
  const [askedAgainst, setAskedAgainst] = useState("");
  const choose = useCurveChoice();
  if (shown.view === "many") {
    const onDays: CurveOnDays = { ...shown.onDays, lines: shown.onDays.lines.map((line) => ({ ...line, points: decodeCurvePoints(line.points) })) };
    const earlier = onDays.lines.slice(1);
    const against = earlier.find(({ day }) => day === askedAgainst) ?? earlier[0];
    return (
      <div className="curve-main">
        <CurveCard chart={<CurveDays {...onDays} />} narrowControls={narrowControls}>
          <CurveDaysChanges onDays={onDays} against={against} />
        </CurveCard>
        <CurveDaysTable lines={onDays.lines} against={against?.day} onChooseAgainst={setAskedAgainst} onChooseMaturity={(key) => choose(onDays.curve, key)} note={onDays.tableNote} />
      </div>
    );
  }
  if (shown.view === "three") {
    const curves: CurvesOfDay = {
      ...shown.curves,
      points: { nominal: decodeCurvePoints(shown.curves.points.nominal), real: decodeCurvePoints(shown.curves.points.real), implied: decodeCurvePoints(shown.curves.points.implied) },
    };
    return (
      <div className="curve-main">
        <CurveCard chart={<ThreeCurves curves={curves} wanted={wantedCurves} onWant={setWantedCurves} />} narrowControls={narrowControls}>
          <ThreeCurvesExplanation curves={curves} wanted={wantedCurves} />
        </CurveCard>
        {shown.table}
      </div>
    );
  }
  return (
    <div>
      <CurveCard narrowControls={narrowControls}>{shown.reason}</CurveCard>
    </div>
  );
}

// Send table values across the browser boundary instead of every rendered cell.
// Import from here, not from the file itself.
export { CurveTermsTable } from "./curve-terms-table";
export { SlopesCard } from "./slopes-card";
export { CurveNumbers } from "./curve-numbers";
export { CalculationNotes } from "./calculation-notes";
export { HistorySummary } from "./history-summary";
