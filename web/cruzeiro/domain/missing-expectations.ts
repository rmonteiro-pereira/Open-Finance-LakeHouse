// Why a day or a meeting has no estimate from the DI futures or no chance from the options, in words.
import { TARGET_NOT_PUBLISHED } from "./copom-decisions";
import type { CopomDay, MeetingOutlook } from "./copom-day";

/** The reasons that the tables store. A code that is not here gets the general sentence, so a new one never leaves the page without words. */
const DI_REASONS: Record<string, string> = {
  calendar_not_published: "Calendário ainda não publicado.",
  no_usable_contract: "Nenhum contrato atinge a liquidez mínima para o ajuste neste dia.",
  past_last_contract: "Sem contrato líquido neste intervalo.",
  poor_fit: "Os contratos deste dia não cabem em um mesmo caminho da Selic: o ajuste erra mais de 3 pontos-base.",
  target_not_published: TARGET_NOT_PUBLISHED,
};
const CHANCE_REASONS: Record<string, string> = {
  calendar_not_published: "Calendário ainda não publicado.",
  no_options: "O arquivo da B3 deste dia veio sem opções desta reunião.",
  no_option_price: "A B3 não publicou preço de referência para as opções desta reunião.",
  no_price_for_decision: "Nenhuma opção com preço correspondia à decisão tomada.",
  // Not a code of the table: the page uses it for a decision without a row there.
  not_available: "A chance da véspera não está disponível agora.",
  no_trade_date_before: "Sem pregão com dado antes da reunião.",
};
const UNKNOWN_REASON = "A tabela deste dia não traz o motivo.";

/** What the page says of a whole source that a release does not carry, or that could not be read. Each sentence is true of either case. */
export const FOCUS_UNAVAILABLE = "O Focus não está disponível agora.";
export const DI_UNAVAILABLE = "O DI futuro da B3 não está disponível agora.";
export const OPTIONS_UNAVAILABLE = "As opções de Copom da B3 não estão disponíveis agora.";
const DAY_WITHOUT_OPTIONS = "O arquivo da B3 deste dia veio sem as opções de Copom.";
const DAY_WITHOUT_PRICES = "A B3 não publicou preço de referência para as opções de Copom deste dia.";

export function diReason(code: string | null): string {
  return DI_REASONS[code ?? ""] ?? UNKNOWN_REASON;
}

export function chanceReason(code: string | null): string {
  return CHANCE_REASONS[code ?? ""] ?? UNKNOWN_REASON;
}

/** The meetings with a public date, whose reasons are about the day and not about the calendar. */
function datedOutlooks({ outlooks }: CopomDay): MeetingOutlook[] {
  return outlooks.filter(({ date }) => date !== null);
}

/** Why a day has no forecast at all from Focus, or null when it has one or when no survey was public yet. */
export function dayWithoutFocus({ focusUnavailable }: CopomDay): string | null {
  return focusUnavailable ? FOCUS_UNAVAILABLE : null;
}

/** Why no meeting of a day has an estimate from the DI futures, or null when one has. */
export function dayWithoutDi(day: CopomDay): string | null {
  if (!day.outlooks.length) return DI_UNAVAILABLE;
  if (day.outlooks.some(({ di }) => di !== null)) return null;
  return diReason((datedOutlooks(day)[0] ?? day.outlooks[0]).diMissing);
}

/** Why no meeting of a day has a chance, or null when one has. */
export function dayWithoutChances(day: CopomDay): string | null {
  if (!day.outlooks.length) return OPTIONS_UNAVAILABLE;
  // The sums and the prices are in two tables. Sums without any price mean that the second one is not there.
  if (day.outlooks.some(({ total }) => total !== null)) return day.prices.length ? null : OPTIONS_UNAVAILABLE;
  return day.outlooks.some(({ chanceMissing }) => chanceMissing === "no_option_price") ? DAY_WITHOUT_PRICES : DAY_WITHOUT_OPTIONS;
}
