import type { CurvePeriod } from "../domain/curve-history";
import { curveAddress } from "../domain/curve-query";
import { shortMonthLabel } from "../domain/numbers";
import { CURVE_LABELS, type CurveName, type CurvePoint } from "../domain/rate-curve";
import { RateOptions, type RateOption } from "./rate-options";

const PERIOD_NAMES: Record<CurvePeriod, string> = { "1M": "1 mês", "3M": "3 meses", "6M": "6 meses", "1A": "1 ano", "2A": "2 anos", "5A": "5 anos" };

type MaturityChoiceProps = {
  curve: CurveName;
  points: CurvePoint[];
  chosen?: CurvePoint;
  period: CurvePeriod;
  periods: CurvePeriod[];
};

/** The title of the history, the maturities of the curve on the day, and the period. The buttons do what a click on the chart does. */
export function MaturityChoice({ curve, points, chosen, period, periods }: MaturityChoiceProps) {
  const maturityOptions = points.map(({ key, maturity }): RateOption => [curveAddress(curve, key), shortMonthLabel(maturity)]);
  const periodOptions = periods.map((name): RateOption => [name, name, PERIOD_NAMES[name]]);
  return (
    <>
      <h2>{`História de um vencimento: ${CURVE_LABELS[curve].toLowerCase()}, ${chosen ? shortMonthLabel(chosen.maturity) : "sem dado"}`}</h2>
      <RateOptions id="maturities" field="curve" label="Vencimento" value={curveAddress(curve, chosen?.key ?? "")} options={maturityOptions} />{" "}
      <RateOptions id="periods" field="period" label="Período" value={period} options={periodOptions} />
    </>
  );
}
