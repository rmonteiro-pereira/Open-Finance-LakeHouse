"use client";

import { useCallback, useMemo } from "react";
import { dateLabel } from "../domain/numbers";
import { CURVE_LABELS, CURVE_NAMES, type CurveName, type CurvePoints } from "../domain/rate-curve";
import { CurveCardChart, CurveCardExplanation } from "./curve-card";
import { CurveChart, type DrawnCurve } from "./curve-chart";
import { EmptyPlot } from "./empty-plot";
import { LineSwatch } from "./line-swatch";
import { COMPARED_LINE_WIDTH, MAIN_LINE_WIDTH, rateLineStyle } from "./rate-line-styles";
import { ToggleChips, type ToggleChip } from "./toggle-chips";
import { useCurveChoice } from "./use-curve-choice";

/** The curves of one day. */
export type CurvesOfDay = {
  day: string;
  points: CurvePoints;
  chosen: { curve: CurveName; key: string };
  /** Why the day has no real rate at all, when that is known. Only the fixed rates are then drawn. */
  missingRealReason: string | null;
};

/** Each curve keeps its colour. The first one drawn is wider. */
function curveStyle(curve: CurveName, position: number) {
  return rateLineStyle(CURVE_NAMES.indexOf(curve), position === 0 ? MAIN_LINE_WIDTH : COMPARED_LINE_WIDTH);
}

/** Turn a curve on or off. The last one stays. */
function withCurveToggled(shown: CurveName[], curve: CurveName): CurveName[] {
  if (!shown.includes(curve)) return [...shown, curve];
  return shown.length > 1 ? shown.filter((name) => name !== curve) : shown;
}

/** The curves to draw: those that the reader wants or, on a day without real rates, the fixed one alone. */
function shownCurves({ points, missingRealReason }: CurvesOfDay, wanted: CurveName[]): CurveName[] {
  return missingRealReason !== null && points.nominal.length > 0 ? ["nominal"] : wanted;
}

type ThreeCurvesProps = {
  curves: CurvesOfDay;
  /** The curves that the reader wants on the chart, in the order in which they were turned on. */
  wanted: CurveName[];
  onWant: (wanted: CurveName[]) => void;
};

/** The fixed, real and implied curves of one day. The browser has all of them, so turning one off asks for nothing. */
export function ThreeCurves({ curves, wanted, onWant }: ThreeCurvesProps) {
  const { day, points, chosen, missingRealReason } = curves;
  const choose = useCurveChoice();
  const chooseOnLine = useCallback((curve: string, key: string) => choose(curve as CurveName, key), [choose]);
  const shown = useMemo(() => shownCurves(curves, wanted), [curves, wanted]);
  const lines = useMemo(
    () => shown.map((curve, position): DrawnCurve => ({ curve, key: curve, name: CURVE_LABELS[curve], style: curveStyle(curve, position), points: points[curve] })),
    [shown, points],
  );
  const chips = CURVE_NAMES.map((curve, index): ToggleChip => {
    const position = shown.indexOf(curve);
    const isMissing = missingRealReason !== null && curve !== "nominal";
    return {
      value: curve,
      label: CURVE_LABELS[curve],
      note: isMissing ? " · sem dado" : undefined,
      pressed: position >= 0,
      sample: <LineSwatch {...curveStyle(curve, position < 0 ? index : position).swatch} />,
      disabled: isMissing,
    };
  });
  return (
    <CurveCardChart
      title={`Três curvas em ${dateLabel(day)}`}
      toolbar={<ToggleChips label="Curvas" id="curve-controls" chips={chips} onToggle={(curve) => onWant(withCurveToggled(wanted, curve as CurveName))} />}
      missing={missingRealReason ? `${missingRealReason} A tela mostra só a prefixada.` : ""}
    >
      {lines.some((line) => line.points.length) ? (
        <CurveChart lines={lines} names="aboveBelow" chosen={{ line: chosen.curve, key: chosen.key }} onChoose={chooseOnLine} />
      ) : (
        <EmptyPlot reason={missingRealReason}>
          {!missingRealReason && !shown.includes("nominal") && (
            <button type="button" onClick={() => onWant([...wanted, "nominal"])}>
              Mostrar curva prefixada
            </button>
          )}
        </EmptyPlot>
      )}
    </CurveCardChart>
  );
}

/** What the distance between the lines means, when both are drawn. */
export function ThreeCurvesExplanation({ curves, wanted }: { curves: CurvesOfDay; wanted: CurveName[] }) {
  const shown = shownCurves(curves, wanted);
  const isDrawn = (curve: CurveName) => shown.includes(curve) && curves.points[curve].length > 0;
  return (
    <CurveCardExplanation>
      {isDrawn("nominal") && isDrawn("real") ? "A distância entre a prefixada e o juro real é, quase toda, a inflação implícita." : "Taxas dos vencimentos das curvas desenhadas neste dia."}
    </CurveCardExplanation>
  );
}
