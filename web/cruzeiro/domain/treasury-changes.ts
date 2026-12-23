import { basisPointChange, basisPointUnit, dateLabel, number, rateText } from "./numbers";
import { BOND_TYPE_NAMES, type BondType } from "./treasury-bonds";
import type { DayBond } from "./treasury-day";

/** How far back the page can compare: calendar days and the words for them. */
export const COMPARISON_DISTANCES = [
  ["1", "1 dia"],
  ["7", "1 semana"],
  ["30", "1 mês"],
  ["365", "1 ano"],
] as const;
export type ComparisonDistance = (typeof COMPARISON_DISTANCES)[number][0];

/** A bond with its sell rate on an earlier day and the change since then in basis points. */
export type BondChange = DayBond & { earlierRate: number | null; change: number | null };
type Move = BondChange & { change: number };

/** Compare each bond with the same bond on the earlier day, never with another one of the same maturity. */
export function bondChanges(bonds: DayBond[], earlierBonds: DayBond[]): BondChange[] {
  const earlierRates = new Map(earlierBonds.map((bond) => [bond.key, bond.rate]));
  return bonds.map((bond) => {
    const earlierRate = earlierRates.get(bond.key) ?? null;
    return { ...bond, earlierRate, change: basisPointChange(bond.rate, earlierRate) };
  });
}

function directionWord(change: number, words: { fall: string; rise: string; none: string }): string {
  if (change === 0) return words.none;
  return change < 0 ? words.fall : words.rise;
}

/** How many bonds fell and how many rose. */
function directionSentence(moves: Move[], interval: string, typeWords: string): string {
  const directions = [
    { count: moves.filter(({ change }) => change < 0).length, verb: "caiu" },
    { count: moves.filter(({ change }) => change > 0).length, verb: "subiu" },
  ].filter(({ count }) => count > 0);
  if (!directions.length) return `Em ${interval}, as taxas não mudaram nos ${moves.length} títulos ${typeWords}.`;
  const [first, second] = directions;
  const amount = first.count === moves.length ? `todos os ${moves.length}` : `${first.count} dos ${moves.length}`;
  const other = second ? ` e ${second.verb} em ${second.count}` : "";
  return `Em ${interval}, a taxa ${first.verb} em ${amount} títulos ${typeWords}${other}.`;
}

/** The biggest change, with its bond and rates when at most two bonds share it. */
function biggestChangeSentence(moves: Move[]): string {
  const biggest = Math.max(...moves.map(({ change }) => Math.abs(change)));
  if (!biggest) return "";
  const tied = moves.filter(({ change }) => Math.abs(change) === biggest);
  let direction = "variação";
  if (tied.every(({ change }) => change < 0)) direction = "queda";
  if (tied.every(({ change }) => change > 0)) direction = "alta";
  const size = `${number(biggest, 0)} ${basisPointUnit(biggest)}`;
  if (tied.length > 2) return ` A maior ${direction} foi de ${size}, em ${tied.length} títulos.`;
  const names = tied.map(({ name }) => name).join(" e no ");
  const rates = new Set(tied.map(({ earlierRate, rate }) => `de ${rateText(earlierRate)} para ${rateText(rate)}`));
  return ` A maior ${direction} foi no ${names}: ${[...rates].join("; ")}, ${size}.`;
}

/** The first sentence of the page: what changed in the bonds of one type. */
export function openingSentence(type: BondType, bonds: BondChange[], distance: ComparisonDistance): string {
  const moves = bonds.filter((bond): bond is Move => bond.change !== null);
  if (!moves.length) return `Sem dado para comparar os títulos ${BOND_TYPE_NAMES[type]} neste intervalo.`;
  const interval = COMPARISON_DISTANCES.find(([days]) => days === distance)![1];
  const typeName = type === "prefixado" ? "prefixados" : BOND_TYPE_NAMES[type];
  const typeWords = typeName + (bonds.some((bond) => !bond.isQuoted) ? " com cotação" : "");
  if (bonds.length > 1) return directionSentence(moves, interval, typeWords) + biggestChangeSentence(moves);
  const [{ change, earlierRate, rate }] = moves;
  const verb = directionWord(change, { fall: "caiu", rise: "subiu", none: "ficou igual" });
  return `Há um título ${typeWords} no dia. Em ${interval}, sua taxa ${verb}: de ${rateText(earlierRate)} para ${rateText(rate)}.`;
}

/** Why some cells of the table have no value. */
export function missingValueReasons(bonds: BondChange[]): string {
  const quoted = bonds.filter((bond) => bond.isQuoted);
  const reasons = quoted
    .filter(({ change }) => change === null)
    .map(({ name, firstQuoteDate }) => `${name}: sem dado na comparação${firstQuoteDate ? `; primeiro registro em ${dateLabel(firstQuoteDate)}` : ""}.`);
  if (quoted.some(({ buyRate }) => buyRate === null)) reasons.push("Taxa de compra sem dado: o arquivo do Tesouro veio sem ela.");
  return reasons.join(" ");
}
