"use client";

import { useCallback, useMemo, useState, type ReactNode } from "react";
import { dateLabel } from "../domain/numbers";
import { CURVE_LABELS, CURVE_NAMES, type CurveName, type CurvePoints } from "../domain/rate-curve";
import { CurveCard } from "./curve-card";
import { CurveChart, type DrawnCurve } from "./curve-chart";
import { EmptyPlot } from "./empty-plot";
import { LineSwatch } from "./line-swatch";
import { COMPARED_LINE_WIDTH, MAIN_LINE_WIDTH, rateLineStyle } from "./rate-line-styles";
import { ToggleChips, type ToggleChip } from "./toggle-chips";
import { useCurveChoice } from "./use-curve-choice";

/** Each curve keeps its colour. The first one drawn is wider. */
function curveStyle(curve: CurveName, position: number) {
  return rateLineStyle(CURVE_NAMES.indexOf(curve), position === 0 ? MAIN_LINE_WIDTH : COMPARED_LINE_WIDTH);
}

/** Turn a curve on or off. The last one stays. */
function withCurveToggled(shown: CurveName[], curve: CurveName): CurveName[] {
  if (!shown.includes(curve)) return [...shown, curve];
  return shown.length > 1 ? shown.filter((name) => name !== curve) : shown;
}

type ThreeCurvesProps = {
  day: string;
  points: CurvePoints;
  chosen: { curve: CurveName; key: string };
  /** Why the day has no real rate at all, when that is known. Only the fixed rates are then drawn. */
  missingRealReason: string | null;
  narrowControls: ReactNode;
};

/** The fixed, real and implied curves of one day. The browser has all of them, so turning one off asks for nothing. */
export function ThreeCurves({ day, points, chosen, missingRealReason, narrowControls }: ThreeCurvesProps) {
  const [wanted, setWanted] = useState<CurveName[]>([...CURVE_NAMES]);
  const choose = useCurveChoice();
  const chooseOnLine = useCallback((curve: string, key: string) => choose(curve as CurveName, key), [choose]);
  const onlyNominal = missingRealReason !== null && points.nominal.length > 0;
  const shown = useMemo((): CurveName[] => (onlyNominal ? ["nominal"] : wanted), [onlyNominal, wanted]);
  const lines = useMemo(
    () => shown.map((curve, position): DrawnCurve => ({ curve, key: curve, name: CURVE_LABELS[curve], style: curveStyle(curve, position), points: points[curve] })),
    [shown, points],
  );
  const chips = CURVE_NAMES.map((curve, index): ToggleChip => {
    const position = shown.indexOf(curve);
    const isMissing = missingRealReason !== null && curve !== "nominal";
    return {
      value: curve,
      label: isMissing ? `${CURVE_LABELS[curve]} · sem dado` : CURVE_LABELS[curve],
      pressed: position >= 0,
      sample: <LineSwatch {...curveStyle(curve, position < 0 ? index : position).swatch} />,
      disabled: isMissing,
    };
  });
  const hasPoints = (curve: CurveName) => shown.includes(curve) && points[curve].length > 0;
  const chart = lines.some((line) => line.points.length) ? (
    <CurveChart lines={lines} names="aboveBelow" chosen={{ line: chosen.curve, key: chosen.key }} onChoose={chooseOnLine} />
  ) : (
    <EmptyPlot reason={missingRealReason}>
      {!missingRealReason && !shown.includes("nominal") && (
        <button type="button" onClick={() => setWanted([...wanted, "nominal"])}>
          Mostrar curva prefixada
        </button>
      )}
    </EmptyPlot>
  );
  return (
    <CurveCard
      title={`Três curvas em ${dateLabel(day)}`}
      toolbar={<ToggleChips label="Curvas" id="curve-controls" chips={chips} onToggle={(curve) => setWanted((current) => withCurveToggled(current, curve as CurveName))} />}
      missing={missingRealReason ? `${missingRealReason} A tela mostra só a prefixada.` : ""}
      chart={chart}
      narrowControls={narrowControls}
      explanation={
        hasPoints("nominal") && hasPoints("real") ? "A distância entre a prefixada e o juro real é, quase toda, a inflação implícita." : "Taxas dos vencimentos das curvas desenhadas neste dia."
      }
    />
  );
}
