import { dateLabel } from "./numbers";

/** What the notes say about the days of B3's files. */
export type FuturesCoverage = { days: string[]; daysWithoutReal: number };

const CONTRACTS_NOTE =
  "DI futuro: contratos da B3 que fixam o juro até uma data. DAP: contrato da B3 que fixa o juro acima da inflação (IPCA). Ajuste: taxa de referência publicada pela B3 no fechamento.";
const RATES_NOTE =
  "Prefixada: juro nominal contratado. Juro real: taxa acima do IPCA. Inflação implícita: inflação que iguala as duas taxas; inclui prêmio de risco e não é previsão pura.";
const LIQUIDITY_NOTE =
  "DI: vencimentos trimestrais com ao menos 10 mil contratos no dia principal. DAP: ao menos mil contratos e prazo mínimo de um ano. As comparações usam os mesmos contratos.";
const INTERPOLATION_NOTE =
  "Interpolação entre cotações pela taxa a termo constante, em anos de 252 dias úteis. Nenhuma taxa é estimada fora do intervalo disponível. " +
  "Tesouro: pontos vazados têm juros semestrais; os prazos fixos usam só os títulos sem cupons.";

const COUNTS_IN_WORDS = ["zero", "um", "dois", "três", "quatro", "cinco", "seis", "sete", "oito", "nove", "dez"];
/** Business days for which B3 has no file, near the start of the data. Later gaps would show in the count of days. */
const DAYS_WITHOUT_FILE = ["2025-12-24", "2025-12-31"];

/** How many days of B3's files there are, and on how many of them the real rates are missing. The numbers follow the release. */
function coverageNote({ days, daysWithoutReal }: FuturesCoverage): string {
  const missesBoth = DAYS_WITHOUT_FILE.every((day) => day > days[0] && !days.includes(day));
  const range = `Há ${days.length} dias de B3 entre ${dateLabel(days[0])} e ${dateLabel(days[days.length - 1])}${missesBoth ? "; não há arquivo em 24 e 31/12/2025" : ""}.`;
  if (!daysWithoutReal) return range;
  const count = `${COUNTS_IN_WORDS[daysWithoutReal] ?? daysWithoutReal} ${daysWithoutReal === 1 ? "dia" : "dias"}`;
  return `${range} Em ${count}, o arquivo veio sem DAP: juro real e inflação implícita ficam sem dado, inclusive nas comparações.`;
}

function treasuryNote(lastDay: string): string {
  return `Tesouro Direto: cotações de venda dos últimos cinco anos, até ${dateLabel(lastDay)}. A Selic meta vem das decisões do Banco Central; é o objetivo do Copom para a taxa básica.`;
}

/** The rules behind the numbers of the page, one paragraph each. A source that the release does not carry is left out. */
export function calculationNotes(futures: FuturesCoverage, treasuryDays: string[]): string[] {
  const hasFutures = futures.days.length > 0;
  return [
    ...(hasFutures ? [CONTRACTS_NOTE] : []),
    RATES_NOTE,
    ...(hasFutures ? [LIQUIDITY_NOTE] : []),
    INTERPOLATION_NOTE,
    ...(hasFutures ? [coverageNote(futures)] : []),
    ...(treasuryDays.length ? [treasuryNote(treasuryDays[treasuryDays.length - 1])] : []),
  ];
}
