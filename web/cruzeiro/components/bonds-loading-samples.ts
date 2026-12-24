import type { RateFigure } from "../domain/rate-figure";
import type { SummaryItem } from "../domain/rate-history";
import { dateLabel } from "../domain/numbers";
import { parseBondKey } from "../domain/treasury-bonds";
import { bondColumns, bondsOfType, defaultBond, treasuryDay, unquotedBond, type BondGroup, type DayBond } from "../domain/treasury-day";
import { bondNotes } from "../domain/treasury-notes";
import type { TreasuryQuote } from "../domain/treasury-rows";

/*
 * The sample texts are those of a typical day, so that every bar has the size and the line breaks of the text that replaces it.
 * The rates and prices are made up, and no digit of any text reaches the page.
 */

/**
 * The bonds that the Treasury quotes, as of December 2026: product, code and maturities. A matured bond leaves the loading page by itself.
 *
 * Needs care by hand: the Treasury usually issues new bonds early in the year. A new one, or one that leaves the source before its maturity,
 * has to be changed here. Until then the loading page is one row per bond shorter or taller than the loaded one.
 */
const QUOTED_BONDS: [product: string, code: string, maturities: string[]][] = [
  ["Tesouro Prefixado", "LTN", ["2027-01-01", "2028-01-01", "2029-01-01", "2031-01-01", "2032-01-01"]],
  ["Tesouro Prefixado com Juros Semestrais", "NTN-F", ["2027-01-01", "2029-01-01", "2031-01-01", "2033-01-01", "2035-01-01", "2037-01-01"]],
  ["Tesouro IPCA+", "NTN-B Principal", ["2029-05-15", "2032-08-15", "2035-05-15", "2040-08-15", "2045-05-15", "2050-08-15"]],
  ["Tesouro IPCA+ com Juros Semestrais", "NTN-B", ["2030-08-15", "2032-08-15", "2035-05-15", "2037-05-15", "2040-08-15", "2045-05-15", "2050-08-15", "2055-05-15", "2060-08-15"]],
  ["Tesouro Selic", "LFT", ["2027-03-01", "2028-03-01", "2029-03-01", "2031-03-01"]],
  ["Tesouro Educa+", "Tesouro Educa+", yearly(2030, 2048, 1)],
  ["Tesouro Renda+ Aposentadoria Extra", "Tesouro RendA+", yearly(2049, 2084, 5)],
  ["Tesouro IGPM+ com Juros Semestrais", "NTN-C", ["2031-01-01"]],
];
/** Sold without a rate or a price. */
const UNQUOTED_BOND = { product: "Tesouro Reserva", key: "Tesouro Reserva:2036-01-01" };

/** The bonds that end in the middle of December, one every `step` years. */
function yearly(firstYear: number, lastYear: number, step: number): string[] {
  return Array.from({ length: (lastYear - firstYear) / step + 1 }, (_, index) => `${firstYear + index * step}-12-15`);
}

const DAY_IN_MILLISECONDS = 86_400_000;
const YEAR_IN_MILLISECONDS = 365.25 * DAY_IN_MILLISECONDS;

function isTradingDay(day: Date): boolean {
  const isWeekend = day.getUTCDay() === 0 || day.getUTCDay() === 6;
  const isNewYear = day.getUTCMonth() === 0 && day.getUTCDate() === 1;
  return !isWeekend && !isNewYear;
}

/**
 * The day whose quotes the loaded page most likely shows: the last trading day before today, since the quotes of a day come out after it.
 * A bond is quoted until the last trading day before its maturity, so one that ends on 1 January stays on the page for the first days of the year.
 * New Year is the only holiday on which a bond matures. The other holidays do not change which bonds are left.
 */
export function likelyQuoteDay(today: string): string {
  let day = new Date(Date.parse(today) - DAY_IN_MILLISECONDS);
  while (!isTradingDay(day)) day = new Date(day.getTime() - DAY_IN_MILLISECONDS);
  return day.toISOString().slice(0, 10);
}

function quoteOf(product: string, code: string, maturity: string, day: string): TreasuryQuote {
  return {
    date: day,
    bond: product,
    bond_key: `${code}:${maturity}`,
    bond_type: "other",
    maturity,
    years_to_maturity: (Date.parse(maturity) - Date.parse(day)) / YEAR_IN_MILLISECONDS,
    yield: null,
    buy_rate: null,
    sell_price: null,
    source: "tesouro_direto",
  };
}

/** The bonds of a sample day in the places that the loaded page gives them. */
export type SampleDay = { opening: DayBond[]; chosen: DayBond | null; columns: BondGroup[][]; count: number; unquoted: DayBond[] };

/** The sample day of a page that is drawn on a given date. Order, columns and the chosen bond follow the rules of the loaded page. */
export function sampleDay(today: string): SampleDay {
  const day = likelyQuoteDay(today);
  const quotes = QUOTED_BONDS.flatMap(([product, code, maturities]) => maturities.map((maturity) => quoteOf(product, code, maturity, day)));
  const unquoted = unquotedBond({ ...parseBondKey(UNQUOTED_BOND.key)!, name: UNQUOTED_BOND.product, indexer: "", quoteDate: null, rate: null, buyRate: null, price: null });
  const bonds = [...treasuryDay(quotes, []), ...(unquoted ? [unquoted] : [])].filter((bond) => bond.maturity > day);
  const opening = bondsOfType(bonds, "prefixado");
  return { opening, chosen: defaultBond(opening), columns: bondColumns(bonds), count: bonds.length, unquoted: bonds.filter((bond) => !bond.isQuoted) };
}

/** The select of the browser is as wide as its longest option. These letters are as wide as the year of a typical name. */
export function optionName(name: string): string {
  return name.replace(/\d{4}$/, "nnnn");
}

export function sampleReading(count: number): string {
  const opening = `Em 1 mês, a taxa caiu em ${count - 1} dos ${count} títulos prefixados e subiu em 1.`;
  return `${opening} A maior queda foi no Prefixado com juros semestrais 2029: de 11,11% para 10,00%, 111 pontos-base.`;
}

export function sampleFigures(maturity: string): RateFigure[] {
  return [
    { name: "Taxa de compra", value: "10,00%", notes: ["Para quem compra e leva até o vencimento."] },
    { name: "Taxa de venda", value: "10,11%", notes: ["Para quem vende antes do vencimento. 11 pontos-base acima da taxa de compra."] },
    { name: "Preço de venda", value: "R$\u00a0500,00", notes: ["Uma unidade na venda antecipada."] },
    // One digit less than most bonds have. The letters in place of the digits are a little wider, and the line would break where the loaded one does not.
    { name: "Vencimento", value: dateLabel(maturity), notes: ["1,0 anos · 261 dias úteis até esta data."] },
    { name: "Juros no caminho", value: "Nenhum", notes: ["Paga tudo de uma vez, no vencimento."] },
  ];
}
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

export const SAMPLE_NOTES = bondNotes("2021-12-20", "2026-12-18");
