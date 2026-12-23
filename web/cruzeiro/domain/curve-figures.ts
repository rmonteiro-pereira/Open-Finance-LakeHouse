import { isInverted, slopeOn, type SlopeName } from "./curve-slope";
import { basisPointChange, basisPointUnit, rateText, shortDateLabel, shortMonthLabel, signedPoints, wholePoints } from "./numbers";
import { termRate, type CurveDay, type CurveName } from "./rate-curve";
import type { RateFigure } from "./rate-figure";

/** A headline figure whose unit is written smaller, after the number. */
export type CurveFigure = RateFigure & { unit?: string };

/** The day on screen and those that its figures are compared with. Each is absent before the first day of the source. */
export type FigureDays = { shown?: CurveDay; dayBefore?: CurveDay; monthBefore?: CurveDay };

const HEADLINE_SLOPE: SlopeName = "2-5";

type RateMeasure = { name: string; years: number; curve: CurveName; note: string };
const FIVE_YEAR_MEASURES: RateMeasure[] = [
  { name: "Juro de 5 anos", years: 5, curve: "nominal", note: "Quanto o mercado pede por ano para manter a taxa fixa por cinco anos." },
  { name: "Juro real de 5 anos", years: 5, curve: "real", note: "O que sobra por ano acima da inflação (IPCA)." },
  { name: "Inflação implícita de 5 anos", years: 5, curve: "implied", note: "A inflação que iguala o prefixado ao juro real." },
];

/** The first figure says between which dates its rate holds. */
function twoYearMeasure(shown: CurveDay | undefined): RateMeasure {
  const end = shown?.terms.find(({ years }) => years === 2)?.date;
  const note = shown ? `Taxa fixa por ano para emprestar de ${shortDateLabel(shown.day)} até ${end ? shortMonthLabel(end) : "o prazo de 2 anos"}.` : "";
  return { name: "Juro de 2 anos", years: 2, curve: "nominal", note };
}

function changesText(dayChange: number | null, monthChange: number | null): string {
  const written = (change: number | null) => (change === null ? "sem dado" : signedPoints(change));
  return `1 dia ${written(dayChange)} · 1 mês ${written(monthChange)}`;
}

function rateFigure({ name, years, curve, note }: RateMeasure, { shown, dayBefore, monthBefore }: FigureDays, missingReason: string): CurveFigure {
  const rate = termRate(shown, years, curve);
  if (rate === null) return { name, value: "sem dado", notes: [missingReason] };
  const changeFrom = (earlier: CurveDay | undefined) => basisPointChange(rate, termRate(earlier, years, curve));
  return { name, value: rateText(rate), changes: changesText(changeFrom(dayBefore), changeFrom(monthBefore)), notes: [note] };
}

function slopeNote(slope: number): string {
  if (isInverted(slope)) return "Curva invertida: o prazo de 5 anos paga menos que o de 2.";
  if (wholePoints(slope) === 0) return "Os prazos de 5 e 2 anos têm a mesma taxa em pontos-base.";
  return "Quanto o prazo de 5 anos paga a mais que o de 2.";
}

function slopeFigure({ shown, dayBefore, monthBefore }: FigureDays, missingReason: string): CurveFigure {
  const name = "Inclinação: 5 menos 2 anos";
  const slope = slopeOn(shown, HEADLINE_SLOPE);
  if (slope === null) return { name, value: "sem dado", notes: [missingReason] };
  const changeFrom = (earlier: CurveDay | undefined) => {
    const before = slopeOn(earlier, HEADLINE_SLOPE);
    return before === null ? null : Number((slope - before).toFixed(4));
  };
  return { name, value: signedPoints(slope), unit: basisPointUnit(wholePoints(slope)), changes: changesText(changeFrom(dayBefore), changeFrom(monthBefore)), notes: [slopeNote(slope)] };
}

/** The five numbers at the top of the page. `missingRealReason` is why the day has no real rate at all, when that is known. */
export function curveFigures(days: FigureDays, missingRealReason: string | null): CurveFigure[] {
  const reason = days.shown ? "Sem títulos que delimitem este prazo." : "Dia anterior ao início desta fonte.";
  const rates = [twoYearMeasure(days.shown), ...FIVE_YEAR_MEASURES].map((measure) => {
    const measureReason = measure.curve === "nominal" ? reason : (missingRealReason ?? reason);
    return rateFigure(measure, days, measureReason);
  });
  return [...rates, slopeFigure(days, reason)];
}
