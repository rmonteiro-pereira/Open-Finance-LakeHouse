import { meetingPlace, type CopomDay, type Survey } from "./copom-day";
import type { CopomDecision } from "./copom-decisions";
import { dayWithoutDi, diReason } from "./missing-expectations";
import { basisPointDifference, dateLabel, number, type Point } from "./numbers";

const SURVEY_NOTE = "Focus: última pesquisa publicada até o dia escolhido. A faixa mostra respostas extremas, não um intervalo de confiança. Não antecipamos pesquisas futuras.";
const TARGET_NOTE = "Selic decidida: a meta passa a valer no dia seguinte à reunião. As previsões começam no dia escolhido; o degrau de cada reunião representa a taxa após a decisão.";
const OPTIONS_NOTE =
  "Opções: preços originais da B3 por decisão, com a soma publicada. O aviso de negócio é calculado por reunião e por dia. " +
  "Sem opções no arquivo: a chance fica sem dado e Focus e DI continuam disponíveis.";
const COMPARISON_NOTE =
  "Comparações usam o último pregão até a data pedida, sempre com a data exata. Uma linha sem dado não impede as demais. Até cinco datas por vez; retire uma para acrescentar outra.";
const B3_TERMS = "B3: uso não comercial; dados apenas na tela, sem download.";

/** The target less the effective Selic, in points, on the last day before the chosen one with both. The effective rate comes out on the next business day. */
export function targetGap(decisions: CopomDecision[], effectiveRates: Point[], day: string): number | null {
  const last = effectiveRates.findLast(([date]) => date < day);
  if (!last) return null;
  const target = decisions.findLast(({ effective_date }) => effective_date <= last[0])?.selic_target;
  const points = basisPointDifference(target, last[1]);
  return points === null ? null : points / 100;
}

function gapSentence(gap: number | null): string {
  if (gap === null) return "";
  return ` O diferencial Selic meta e efetiva é ${number(gap)} ponto percentual.`;
}

/** The contracts used end in the January after the last calendar known on the day. */
function lastContractYear({ day, outlooks }: CopomDay): number {
  const years = outlooks.filter(({ date }) => date !== null).map(({ meeting }) => meetingPlace(meeting).year);
  return Math.max(Number(day.slice(0, 4)), ...years) + 1;
}

function fitSentence(day: CopomDay): string {
  const missing = dayWithoutDi(day);
  if (missing === diReason("no_usable_contract")) return "Sem contratos líquidos para o ajuste no dia.";
  if (day.largestFitError === null) return missing ?? "";
  const error = `Maior erro nos contratos deste dia: ${number(day.largestFitError, 3)} pontos-base.`;
  return missing ? `${error} ${missing}` : error;
}

function estimateNote(day: CopomDay, gap: number | null): string {
  return (
    `DI: ajuste dos contratos com ao menos 10 mil contratos negociados, até janeiro de ${lastContractYear(day)}. ` +
    `Mantém a taxa até a próxima reunião e suaviza os saltos seguintes.${gapSentence(gap)} ${fitSentence(day)}`
  );
}

function rangeText(days: string[]): string {
  return `${dateLabel(days[0])} a ${dateLabel(days[days.length - 1])}`;
}

/** The days that each source of the release covers. */
function releaseDaysNote(surveys: Survey[], tradeDays: string[]): string {
  const focus = surveys.length ? `Focus: ${rangeText(surveys.map(({ day }) => day))}.` : "Focus: sem dado disponível agora.";
  if (!tradeDays.length) return focus;
  const sessions = `${tradeDays.length} ${tradeDays.length === 1 ? "pregão" : "pregões"}`;
  return `${focus} B3: ${sessions}, de ${rangeText(tradeDays)}. ${B3_TERMS}`;
}

type NoteFacts = { shown: CopomDay; gap: number | null; surveys: Survey[]; tradeDays: string[] };

/** The rules behind the numbers of the page, one paragraph each. What a release does not carry is not explained. */
export function copomNotes({ shown, gap, surveys, tradeDays }: NoteFacts): string[] {
  const hasB3 = tradeDays.length > 0;
  return [SURVEY_NOTE, TARGET_NOTE, ...(hasB3 ? [estimateNote(shown, gap), OPTIONS_NOTE] : []), COMPARISON_NOTE, releaseDaysNote(surveys, tradeDays)];
}
