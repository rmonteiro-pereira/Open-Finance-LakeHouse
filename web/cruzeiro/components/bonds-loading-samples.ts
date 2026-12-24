import type { RateFigure } from "../domain/rate-figure";
import type { SummaryItem } from "../domain/rate-history";
import { BOND_TYPE_NAMES } from "../domain/treasury-bonds";

/*
 * The sample texts are those of a typical day, so that every bar has the size and the line breaks of the text that replaces it.
 * The rates and prices are made up, and no digit of any text reaches the page.
 */
export const PLAIN_BOND = "Prefixado 2032";
export const COUPON_BOND = "Prefixado com juros semestrais 2031";
export const SAMPLE_FIGURES: RateFigure[] = [
  { name: "Taxa de compra", value: "10,00%", notes: ["Para quem compra e leva até o vencimento."] },
  { name: "Taxa de venda", value: "10,11%", notes: ["Para quem vende antes do vencimento. 11 pontos-base acima da taxa de compra."] },
  { name: "Preço de venda", value: "R$\u00a0500,00", notes: ["Uma unidade na venda antecipada."] },
  // One digit less than most bonds have. The letters in place of the digits are a little wider, and the line would break where the loaded one does not.
  { name: "Vencimento", value: "01/01/2032", notes: ["1,0 anos · 261 dias úteis até esta data."] },
  { name: "Juros no caminho", value: "Nenhum", notes: ["Paga tudo de uma vez, no vencimento."] },
];
export const RATE_SUMMARY: SummaryItem[] = [
  { label: "Última", value: "10,11%" },
  { label: "Menor", value: "10,00%" },
  { label: "Maior", value: "11,11%" },
  { label: "Variação", value: "+11 pontos-base" },
];
export const PRICE_SUMMARY: SummaryItem[] = [
  { label: "Última", value: "R$\u00a0500,00" },
  { label: "Menor", value: "R$\u00a0450,00" },
  { label: "Maior", value: "R$\u00a0550,00" },
  { label: "Variação", value: "R$\u00a050,00" },
];
/** The select of the browser is as wide as its longest option. These letters make this one as wide as the longest name of a typical day. */
export const WIDEST_OPTION = "Prefixado com juros semestrais nnnn";

/** The notes that close the page. A test keeps them equal to those of the loaded one. */
export const SAMPLE_CALCULATIONS = [
  "Fonte: arquivo do Tesouro Direto. Taxa de compra: o que recebe quem compra hoje e leva até o vencimento. Taxa de venda: usada para quem vende antes do vencimento. Preço de venda: valor de uma unidade na venda antecipada.",
  "As taxas são anuais. Um ponto-base é 0,01 ponto percentual; 100 pontos-base são 1 ponto percentual. Variações usam a taxa de venda e são arredondadas pela regra decimal: metade para cima.",
  "Comparamos apenas títulos do mesmo tipo: uma taxa prefixada e uma taxa acima da inflação medem coisas diferentes. Não preenchemos dias ou títulos sem cotação. Datas sem dado usam o dia anterior disponível, com aviso.",
  "Prazo em anos de 252 dias úteis, até a data de vencimento do arquivo. Dias úteis seguem os feriados nacionais do calendário da curva. No Educa+ e Renda+, o vencimento é a última parcela; não calculamos o início dos pagamentos.",
  "Cotações de 20/12/2021 a 18/12/2026. Cada comparação mostra o último dia com dado até a data pedida. Sem interpolação ou extrapolação.",
];

/** The bonds of the type that the page opens with, by maturity. A long name may take two lines, so the order sets where each row stands. */
export const OPENING_BONDS = [PLAIN_BOND, COUPON_BOND, PLAIN_BOND, PLAIN_BOND, COUPON_BOND, PLAIN_BOND, COUPON_BOND, PLAIN_BOND, COUPON_BOND, COUPON_BOND, COUPON_BOND];
/** The row of the bond that the page opens with. */
export const CHOSEN_ROW = 7;

/** Rows of one group that look the same. */
export type SampleRows = { count: number; name: string; code?: string; isChosen?: boolean; isUnquoted?: boolean };
export type SampleGroup = { type: string; rows: SampleRows[] };

/** How many bonds of each kind a typical day has, in the two columns of the full list. */
export const LIST_COLUMNS: SampleGroup[][] = [
  [
    {
      type: BOND_TYPE_NAMES.prefixado,
      rows: [
        { count: 4, name: PLAIN_BOND, code: "LTN" },
        { count: 1, name: PLAIN_BOND, code: "LTN", isChosen: true },
        { count: 6, name: COUPON_BOND, code: "NTN-F" },
      ],
    },
    {
      type: BOND_TYPE_NAMES.ipca,
      rows: [
        { count: 6, name: "IPCA+ 2035", code: "NTN-B Principal" },
        { count: 9, name: "IPCA+ com juros semestrais 2035", code: "NTN-B" },
      ],
    },
    {
      type: BOND_TYPE_NAMES.selic,
      rows: [
        { count: 4, name: "Selic 2029", code: "LFT" },
        { count: 1, name: "Tesouro Reserva 2036", isUnquoted: true },
      ],
    },
  ],
  [
    { type: BOND_TYPE_NAMES.educa, rows: [{ count: 19, name: "Educa+ 2035" }] },
    { type: BOND_TYPE_NAMES.renda, rows: [{ count: 8, name: "Renda+ 2045" }] },
    { type: BOND_TYPE_NAMES.igpm, rows: [{ count: 1, name: "IGP-M+ com juros semestrais 2031", code: "NTN-C" }] },
  ],
];
