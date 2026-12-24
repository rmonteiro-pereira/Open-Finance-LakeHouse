"use client";

import { useState, type ReactNode } from "react";
import { CURVE_NAMES, type CurveName } from "../domain/rate-curve";
import { CurveCard } from "./curve-card";
import { CurveDays, CurveDaysChanges, type CurveOnDays } from "./curve-days";
import { CurveDaysTable } from "./curve-days-table";
import { ThreeCurves, ThreeCurvesExplanation, type CurvesOfDay } from "./three-curves";
import { useCurveChoice } from "./use-curve-choice";

/** What the main part of the page shows: three curves of one day, one curve on several days, or no chart at all. */
export type MarketView =
  | { view: "three"; curves: CurvesOfDay; table: ReactNode }
  | { view: "many"; onDays: CurveOnDays }
  /** `reason` says why, and is absent when the text at the top of the page already does. */
  | { view: "none"; reason?: ReactNode };

/** The main chart with its table. The card is the same in every view, so that the controls inside it stay in use when the view changes. */
export function CurveMarket({ shown, narrowControls }: { shown: MarketView; narrowControls: ReactNode }) {
  // Both choices belong to the browser alone, and last while the reader moves between the views and the days.
  const [wantedCurves, setWantedCurves] = useState<CurveName[]>([...CURVE_NAMES]);
  const [askedAgainst, setAskedAgainst] = useState("");
  const choose = useCurveChoice();
  if (shown.view === "many") {
    const { onDays } = shown;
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
    return (
      <div className="curve-main">
        <CurveCard chart={<ThreeCurves curves={shown.curves} wanted={wantedCurves} onWant={setWantedCurves} />} narrowControls={narrowControls}>
          <ThreeCurvesExplanation curves={shown.curves} wanted={wantedCurves} />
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

export { CurveTermsTable } from "./curve-terms-table";
export { SlopesCard } from "./slopes-card";
export { CurveNumbers } from "./curve-numbers";
export { CalculationNotes } from "./calculation-notes";
export { HistorySummary } from "./history-summary";
