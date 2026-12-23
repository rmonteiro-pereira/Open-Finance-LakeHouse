import { dateLabel } from "./numbers";

const SHARED_NOTES = {
  terms:
    "Prefixada: juro nominal contratado. Juro real: taxa acima do IPCA. Inflação implícita: inflação que iguala as duas taxas; inclui prêmio de risco e não é previsão pura.",
  interpolation:
    "Interpolação entre cotações pela taxa a termo constante, em anos de 252 dias úteis. Nenhuma taxa é estimada fora do intervalo disponível. Tesouro: pontos vazados têm juros semestrais; os prazos fixos usam só os títulos sem cupons.",
};

/** The last paragraph, with the last day of the Tesouro quotes. */
function treasuryNote(lastDay: string): string {
  return `Tesouro Direto: cotações de venda dos últimos cinco anos, até ${dateLabel(lastDay)}. A Selic meta vem das decisões do Banco Central; é o objetivo do Copom para a taxa básica.`;
}

/** The rules behind the numbers of the page, one paragraph each. */
export function calculationNotes(treasuryDays: string[]): string[] {
  const notes = [SHARED_NOTES.terms, SHARED_NOTES.interpolation];
  return treasuryDays.length ? [...notes, treasuryNote(treasuryDays[treasuryDays.length - 1])] : notes;
}
