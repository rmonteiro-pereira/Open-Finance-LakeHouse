import type { RateFigure } from "../components/rate-numbers";
import { basisPointChange, basisPointUnit, dateLabel, number } from "./numbers";
import { priceText, rateText, type DayBond } from "./treasury-day";

const MONTHS = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro", "novembro", "dezembro"];

/** The types that pay in monthly instalments after a start date, and for how many years. */
const INSTALMENT_YEARS: Partial<Record<DayBond["type"], number>> = { educa: 5, renda: 20 };

/** Where the Treasury publishes a bond that has no quote. */
export const UNQUOTED_BOND_SOURCE = "Fonte: Tesouro Transparente, vendas";

/** When a bond pays interest. Half-yearly coupons fall in the month of the maturity and six months from it. */
export function couponSentence({ type, hasCoupon, maturity }: DayBond): string {
  const years = INSTALMENT_YEARS[type];
  if (years) return `Paga em parcelas mensais por ${years} anos, após o início dos pagamentos.`;
  if (!hasCoupon) return "Paga tudo de uma vez, no vencimento.";
  const month = Number(maturity.slice(5, 7)) - 1;
  const [first, second] = [month, (month + 6) % 12].sort((one, other) => one - other);
  return `Em ${MONTHS[first]} e ${MONTHS[second]}.`;
}

function couponFrequency({ type, hasCoupon }: DayBond): string {
  if (INSTALMENT_YEARS[type]) return "Todo mês";
  return hasCoupon ? "A cada 6 meses" : "Nenhum";
}

function sellRateNote({ rate, buyRate }: DayBond): string {
  const spread = basisPointChange(rate, buyRate);
  if (spread === null) return "Diferença sem dado: falta a taxa de compra.";
  const size = Math.abs(spread);
  return `Para quem vende antes do vencimento. ${number(size, 0)} ${basisPointUnit(size)} ${spread >= 0 ? "acima" : "abaixo"} da taxa de compra.`;
}

function termNote({ years, businessDays }: DayBond): string {
  if (businessDays === null) return "Dias úteis até esta data: sem dado.";
  return `${number(years, 1)} anos · ${number(businessDays, 0)} dias úteis até esta data.`;
}

/** The figures of the chosen bond: five of them, or a single one that says why a bond has none. */
export function bondFigures(bond: DayBond): RateFigure[] {
  if (!bond.isQuoted) return [{ name: "Taxa e preço", value: "sem cotação", notes: ["O Tesouro publica as vendas, mas não a taxa nem o preço."] }];
  const buyRateNote = bond.buyRate === null ? "O arquivo do Tesouro veio sem ela." : "Para quem compra e leva até o vencimento.";
  return [
    { name: "Taxa de compra", value: rateText(bond.buyRate), notes: [buyRateNote] },
    { name: "Taxa de venda", value: rateText(bond.rate), notes: [sellRateNote(bond)] },
    { name: "Preço de venda", value: priceText(bond.price), notes: ["Uma unidade na venda antecipada."] },
    { name: "Vencimento", value: dateLabel(bond.maturity), notes: [termNote(bond)] },
    { name: "Juros no caminho", value: couponFrequency(bond), notes: [couponSentence(bond)] },
  ];
}
