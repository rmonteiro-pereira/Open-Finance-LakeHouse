import { dateLabel } from "./numbers";

const SOURCE_NOTE =
  "Fonte: arquivo do Tesouro Direto. Taxa de compra: o que recebe quem compra hoje e leva até o vencimento. " +
  "Taxa de venda: usada para quem vende antes do vencimento. Preço de venda: valor de uma unidade na venda antecipada.";
const RATES_NOTE =
  "As taxas são anuais. Um ponto-base é 0,01 ponto percentual; 100 pontos-base são 1 ponto percentual. Variações usam a taxa de venda e são arredondadas pela regra decimal: metade para cima.";
const COMPARISON_NOTE =
  "Comparamos apenas títulos do mesmo tipo: uma taxa prefixada e uma taxa acima da inflação medem coisas diferentes. " +
  "Não preenchemos dias ou títulos sem cotação. Datas sem dado usam o dia anterior disponível, com aviso.";
const TERM_NOTE =
  "Prazo em anos de 252 dias úteis, até a data de vencimento do arquivo. Dias úteis seguem os feriados nacionais do calendário da curva. " +
  "No Educa+ e Renda+, o vencimento é a última parcela; não calculamos o início dos pagamentos.";

/** The rules behind the numbers of the bonds page, one paragraph each. The days are the first and the last one with quotes. */
export function bondNotes(firstDay: string, lastDay: string): string[] {
  const range = `Cotações de ${dateLabel(firstDay)} a ${dateLabel(lastDay)}.`;
  return [SOURCE_NOTE, RATES_NOTE, COMPARISON_NOTE, TERM_NOTE, `${range} Cada comparação mostra o último dia com dado até a data pedida. Sem interpolação ou extrapolação.`];
}
