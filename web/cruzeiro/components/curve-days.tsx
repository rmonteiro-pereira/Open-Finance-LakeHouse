"use client";

import { useCallback, useMemo, useState, type ReactNode } from "react";
import { curveAddress } from "../domain/curve-query";
import { basisPointDifference, dateLabel, shortDateLabel, type Point } from "../domain/numbers";
import { CURVE_LABELS, CURVE_NAMES, type CurveName } from "../domain/rate-curve";
import { MAX_COMPARED_DAYS } from "../domain/rate-page-query";
import { ChangeBars } from "./chart";
import { CurveCard } from "./curve-card";
import { CurveChart, mainChartMeasures, type DrawnCurve } from "./curve-chart";
import { CurveDateControls, dayLineStyle, type ComparedDistance } from "./curve-date-controls";
import { CurveDaysTable, type DayPoints } from "./curve-days-table";
import { EmptyPlot } from "./empty-plot";
import { LineLimitNote, PinDayButton } from "./pinned-days";
import { RateOptions } from "./rate-options";
import { useCurveChoice } from "./use-curve-choice";

const BAR_MEASURES = mainChartMeasures(true);

/** The changes of each maturity from an earlier day to the chosen one, for the bonds or contracts that both days have. */
function changesBetween(main: DayPoints, earlier: DayPoints): Point[] {
  return main.points.flatMap(({ key, maturity, rate }): Point[] => {
    const change = basisPointDifference(rate, earlier.points.find((point) => point.key === key)?.rate);
    return change === null ? [] : [[maturity, change]];
  });
}

/** The bars under the chart, on its own dates. */
function CurveChanges({ lines, against }: { lines: DayPoints[]; against?: DayPoints }) {
  const bars = useMemo(() => {
    const maturities = lines.flatMap(({ points }) => points.map(({ maturity }) => maturity)).sort();
    if (!against || !maturities.length) return null;
    return { changes: changesBetween(lines[0], against), dateDomain: [maturities[0], maturities[maturities.length - 1]] as [string, string] };
  }, [lines, against]);
  if (!bars || !against) return <div className="plot">Sem dado de comparação: escolha outra data.</div>;
  return <ChangeBars {...bars} measures={BAR_MEASURES} title="Variação · pontos-base" subtitle={`contra ${shortDateLabel(against.day)}`} />;
}

type CurveDaysProps = {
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
  narrowControls: ReactNode;
};

/** One curve on several days: the lines, their changes and the table of the same bonds or contracts. */
export function CurveDays({ curve, chosenKey, lines, distances, pinned, missing, emptyReason, tableNote, narrowControls }: CurveDaysProps) {
  const [askedAgainst, setAskedAgainst] = useState("");
  const choose = useCurveChoice();
  const choosePoint = useCallback((_line: string, key: string) => choose(curve, key), [choose, curve]);
  const days = lines.map(({ day }) => day);
  const [, firstEarlier, ...others] = lines;
  const against = [firstEarlier, ...others].find((line) => line?.day === askedAgainst) ?? firstEarlier;
  const drawn = useMemo(
    () => lines.map(({ day, points }, place): DrawnCurve => ({ curve, key: day, name: dateLabel(day), endName: shortDateLabel(day), style: dayLineStyle(place), points })),
    [curve, lines],
  );
  const hasPoints = lines.some(({ points }) => points.length > 0);
  const curveOptions = CURVE_NAMES.map((name) => [curveAddress(name, chosenKey), CURVE_LABELS[name]] as const);
  const chart = hasPoints ? (
    <CurveChart lines={drawn} names="column" chosen={{ line: days[0], key: chosenKey }} echoesOnEveryLine onChoose={choosePoint} />
  ) : (
    <EmptyPlot reason={emptyReason}>
      {!emptyReason && curve !== "nominal" && (
        <button type="button" onClick={() => choose("nominal", "")}>
          Mostrar curva prefixada
        </button>
      )}
    </EmptyPlot>
  );
  return (
    <div className="curve-main">
      <CurveCard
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
        chart={chart}
        narrowControls={
          <>
            {narrowControls}
            <CurveDateControls days={days} distances={distances} pinned={pinned} className="narrow-controls" />
          </>
        }
        explanation="Taxas dos mesmos vencimentos em cada data. As barras comparam o dia principal com a data acesa na tabela."
      >
        <CurveChanges lines={lines} against={against} />
      </CurveCard>
      <CurveDaysTable lines={lines} against={against?.day} onChooseAgainst={setAskedAgainst} onChooseMaturity={(key) => choose(curve, key)} note={tableNote} />
    </div>
  );
}
