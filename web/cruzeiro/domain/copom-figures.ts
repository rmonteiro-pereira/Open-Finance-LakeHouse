import { diRateOf, medianOf, meetingPlace, optionPrice, outlookOf, type CopomDay, type CopomMeeting } from "./copom-day";
import { FORECAST_NAMES, type ForecastKind } from "./copom-query";
import { chanceText, likeliestDecision } from "./decision-chances";
import { decisionText } from "./decision-text";
import { chanceReason, dayWithoutChances, dayWithoutDi, dayWithoutFocus, diReason, OPTIONS_UNAVAILABLE } from "./missing-expectations";
import { basisPointChange, dateLabel, number, rateText, signedPoints, withMinusSign } from "./numbers";
import type { RateFigure } from "./rate-figure";

const MILLISECONDS_A_DAY = 86_400_000;

/** The Selic in force on a day and the meeting that decided it. */
export type SelicOnDay = { rate: number; meetingDate: string };

/** The day on screen or an earlier one, with the Selic in force on it. The day is absent before the first published one. */
export type FigureDay = { copom?: CopomDay; selic?: SelicOnDay | null };

type FigureDays = {
  shown: { copom: CopomDay; selic: SelicOnDay } | { copom: CopomDay; selic: null; selicMissing: string };
  weekBefore: FigureDay;
  monthBefore: FigureDay;
  /** The next meeting, which may be on the day itself. */
  next?: CopomMeeting;
  /** The last meeting with a known date, whose rate closes the year. */
  yearEnd: string;
};

/** How a number moved since a week and a month before. */
function weekAndMonthText({ weekBefore, monthBefore }: FigureDays, change: (earlier: FigureDay) => number | null, written: (points: number) => string = signedPoints): string {
  const text = (earlier: FigureDay) => {
    const points = change(earlier);
    return points === null ? "sem dado" : written(points);
  };
  return `1 semana ${text(weekBefore)} · 1 mês ${text(monthBefore)}`;
}

function selicFigure(days: FigureDays): RateFigure {
  const { shown } = days;
  if (shown.selic === null) return { name: "Selic hoje", value: "sem dado", notes: [shown.selicMissing] };
  const { selic } = shown;
  const changes = weekAndMonthText(days, (earlier) => basisPointChange(selic.rate, earlier.selic?.rate));
  return { name: "Selic hoje", value: rateText(selic.rate), notes: [changes, `Decidida em ${dateLabel(selic.meetingDate)}.`] };
}

function daysUntil(day: string, meeting: string): string {
  const days = Math.round((Date.parse(meeting) - Date.parse(day)) / MILLISECONDS_A_DAY);
  if (days === 0) return "É hoje.";
  return `Em ${days} ${days === 1 ? "dia" : "dias"}.`;
}

function nextMeetingFigure({ shown, next }: FigureDays): RateFigure {
  const name = "Próxima reunião";
  if (!next?.date) return { name, value: "sem dado", notes: ["Sem data de reunião divulgada."] };
  return { name, value: dateLabel(next.date), notes: [daysUntil(shown.copom.day, next.date), "Data do calendário do Banco Central."] };
}

/** A change of a chance, which is in percent, in points of one decimal. */
function chancePoints(points: number): string {
  const sign = points > 0 ? "+" : "";
  return sign + withMinusSign(number(points / 100, 1));
}

function missingChanceNotes(shown: CopomDay, next: CopomMeeting | undefined): string[] {
  if (dayWithoutChances(shown) === OPTIONS_UNAVAILABLE) return [OPTIONS_UNAVAILABLE];
  const code = outlookOf(shown, next?.key ?? "")?.chanceMissing ?? "no_options";
  return code === "no_options" ? ["Sem opções desta reunião no dia.", "Sem preço desta reunião no arquivo."] : [chanceReason(code)];
}

function likeliestFigure(days: FigureDays): RateFigure {
  const name = "Decisão mais provável";
  const { shown, next } = days;
  const likeliest = next ? likeliestDecision(shown.copom, next.key) : null;
  if (!next || !likeliest) return { name, value: "sem dado", notes: missingChanceNotes(shown.copom, next) };
  const changes = weekAndMonthText(days, ({ copom }) => basisPointChange(likeliest.chance, optionPrice(copom, next.key, likeliest.change)), chancePoints);
  return { name, value: decisionText(likeliest.change), notes: [`${chanceText(likeliest.chance)} de chance pelas opções.`, `${changes} pontos percentuais`] };
}

function yearEndFigure(days: FigureDays, source: ForecastKind, rateOf: (day: CopomDay | undefined, meeting: string) => number | null, note: string): RateFigure {
  const { shown, yearEnd } = days;
  const rate = rateOf(shown.copom, yearEnd);
  const changes = weekAndMonthText(days, ({ copom }) => basisPointChange(rate, rateOf(copom, yearEnd)));
  return { name: `${FORECAST_NAMES[source]} · fim de ${meetingPlace(yearEnd).year}`, value: rateText(rate), notes: [changes, note] };
}

function diNote(day: CopomDay, meeting: string): string {
  const reason = dayWithoutDi(day);
  if (reason === diReason("no_usable_contract")) return "Sem contrato com liquidez mínima para ajustar o DI neste dia.";
  if (reason) return reason;
  const outlook = outlookOf(day, meeting);
  return outlook && outlook.di === null ? diReason(outlook.diMissing) : "Selic estimada nos contratos, com prêmio de risco.";
}

/** The five numbers at the top of the page. */
export function copomFigures(days: FigureDays): RateFigure[] {
  return [
    selicFigure(days),
    nextMeetingFigure(days),
    likeliestFigure(days),
    yearEndFigure(days, "focus", medianOf, dayWithoutFocus(days.shown.copom) ?? "Mediana da Selic após a última reunião do ano."),
    yearEndFigure(days, "di", diRateOf, diNote(days.shown.copom, days.yearEnd)),
  ];
}
