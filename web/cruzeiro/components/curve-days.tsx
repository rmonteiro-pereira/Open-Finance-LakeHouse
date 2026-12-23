"use client";

import { useCallback, useMemo } from "react";
import { curveAddress } from "../domain/curve-query";
import { basisPointDifference, dateLabel, shortDateLabel, type Point } from "../domain/numbers";
import { CURVE_LABELS, CURVE_NAMES, type CurveName } from "../domain/rate-curve";
import { MAX_COMPARED_DAYS } from "../domain/rate-page-query";
import { ChangeBars } from "./chart";
import { CurveCardChart, CurveCardExplanation } from "./curve-card";
import { CurveChart, mainChartMeasures, type DrawnCurve } from "./curve-chart";
import { CurveDateControls, dayLineStyle, type ComparedDistance } from "./curve-date-controls";
import type { DayPoints } from "./curve-days-table";
import { EmptyPlot } from "./empty-plot";
import { LineLimitNote, PinDayButton } from "./pinned-days";
import { RateOptions } from "./rate-options";
import { useCurveChoice } from "./use-curve-choice";

const BAR_MEASURES = mainChartMeasures(true);

/** One curve on several days. */
export type CurveOnDays = {
  curve: CurveName;
  chosenKey: string;
  /** The curve on each day compared, the chosen day first. */
  lines: DayPoints[];
  distances: ComparedDistance[];
  pinned: string[];
  /** The days whose real rates are missing, in words, or an empty text. */
  missing: string;
  /** Why the chosen day has no curve, when that is known. */
  emptyReason: string | null;
  tableNote: string;
};

/** The lines of one curve, a colour for each day, with the days to compare above them. */
export function CurveDays({ curve, chosenKey, lines, distances, pinned, missing, emptyReason }: CurveOnDays) {
  const choose = useCurveChoice();
  const choosePoint = useCallback((_line: string, key: string) => choose(curve, key), [choose, curve]);
  const days = lines.map(({ day }) => day);
  const drawn = useMemo(
    () => lines.map(({ day, points }, place): DrawnCurve => ({ curve, key: day, name: dateLabel(day), endName: shortDateLabel(day), style: dayLineStyle(place), points })),
    [curve, lines],
  );
  const curveOptions = CURVE_NAMES.map((name) => [curveAddress(name, chosenKey), CURVE_LABELS[name]] as const);
  return (
    <CurveCardChart
      title={`${CURVE_LABELS[curve]} em várias datas`}
      toolbar={
        <>
          <RateOptions id="curve-controls" field="curve" label="Curva" value={curveAddress(curve, chosenKey)} options={curveOptions} />
          <PinDayButton day={days[0]} pinned={pinned} comparedCount={days.length} />
          {days.length >= MAX_COMPARED_DAYS && <LineLimitNote id="line-limit" counting="lines" />}
        </>
      }
      dateControls={<CurveDateControls days={days} distances={distances} pinned={pinned} />}
      missing={missing}
    >
      {lines.some(({ points }) => points.length > 0) ? (
        <CurveChart lines={drawn} names="columnAboveBelow" chosen={{ line: days[0], key: chosenKey }} echoesOnEveryLine onChoose={choosePoint} />
      ) : (
        <EmptyPlot reason={emptyReason}>
          {!emptyReason && curve !== "nominal" && (
            <button type="button" onClick={() => choose("nominal", "")}>
              Mostrar curva prefixada
            </button>
          )}
        </EmptyPlot>
      )}
    </CurveCardChart>
  );
}

/** The changes of each maturity from an earlier day to the chosen one, for the bonds or contracts that both days have. */
function changesBetween(main: DayPoints, earlier: DayPoints): Point[] {
  return main.points.flatMap(({ key, maturity, rate }): Point[] => {
    const change = basisPointDifference(rate, earlier.points.find((point) => point.key === key)?.rate);
    return change === null ? [] : [[maturity, change]];
  });
}

/** What stands under the lines: the same days for a narrow screen, and the bars of the changes on the dates of the chart. */
export function CurveDaysChanges({ onDays, against }: { onDays: CurveOnDays; against?: DayPoints }) {
  const { lines, distances, pinned } = onDays;
  const bars = useMemo(() => {
    const maturities = lines.flatMap(({ points }) => points.map(({ maturity }) => maturity)).sort();
    if (!against || !maturities.length) return null;
    return { changes: changesBetween(lines[0], against), dateDomain: [maturities[0], maturities[maturities.length - 1]] as [string, string] };
  }, [lines, against]);
  return (
    <>
      <CurveDateControls days={lines.map(({ day }) => day)} distances={distances} pinned={pinned} className="narrow-controls" />
      {bars && against ? (
        <ChangeBars {...bars} measures={BAR_MEASURES} title="Variação · pontos-base" subtitle={`contra ${shortDateLabel(against.day)}`} />
      ) : (
        <div className="plot">Sem dado de comparação: escolha outra data.</div>
      )}
      <CurveCardExplanation>Taxas dos mesmos vencimentos em cada data. As barras comparam o dia principal com a data acesa na tabela.</CurveCardExplanation>
    </>
  );
}
