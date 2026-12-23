import { slopeOn } from "./curve-slope";
import { basisPointChange, basisPointDifference, basisPointUnit, number, rateText, shortMonthLabel, wholePoints } from "./numbers";
import { curvePoints, type CurveDay } from "./rate-curve";
import { COMPARISON_DISTANCES, type ComparisonDistance } from "./treasury-changes";

type Move = { maturity: string; rate: number; earlierRate: number; change: number };

/** A number of basis points without its sign, for a sentence that already says the direction. */
function amountText(points: number): string {
  const amount = Math.abs(points);
  return `${number(amount, 0)} ${basisPointUnit(amount)}`;
}

function directionText(moves: Move[]): string {
  const falls = moves.filter(({ change }) => change < 0).length;
  const rises = moves.filter(({ change }) => change > 0).length;
  if (falls === moves.length) return "caiu em todos os vencimentos";
  if (rises === moves.length) return "subiu em todos os vencimentos";
  if (!falls && !rises) return "ficou estável em todos os vencimentos";
  const unchanged = moves.length - falls - rises;
  const same = unchanged ? ` e ficou igual em ${unchanged}` : "";
  return `caiu em ${falls}, subiu em ${rises}${same} dos ${moves.length} vencimentos comparados`;
}

/** The first of the largest moves, told apart by the decimals when two of them round to the same number. */
function largestMove(moves: Move[]): Move {
  const size = ({ rate, earlierRate }: Move) => Math.abs(basisPointDifference(rate, earlierRate)!);
  return moves.reduce((largest, move) => (size(move) > size(largest) ? move : largest));
}

function movementText(change: number): string {
  if (change === 0) return "sem variação em pontos-base";
  return `${change < 0 ? "queda" : "alta"} de ${amountText(change)}`;
}

function shapeSentence(day: CurveDay): string {
  const slope = slopeOn(day, "2-5");
  if (slope === null) return "Sem dado para comparar os prazos de 5 e 2 anos.";
  const points = wholePoints(slope);
  if (points === 0) return "Os prazos de 5 e 2 anos têm a mesma taxa em pontos-base.";
  return `O prazo de 5 anos está ${points < 0 ? "abaixo" : "acima"} do de 2 anos em ${amountText(points)}.`;
}

/** The first sentence of the page: how the fixed rates moved since the first comparison, and the shape of the curve. */
export function curveOpeningSentence(day: CurveDay, earlier: CurveDay | undefined, distance: ComparisonDistance): string {
  const earlierRates = new Map(earlier ? curvePoints(day, earlier).nominal.map(({ key, rate }) => [key, rate]) : []);
  const moves = curvePoints(day).nominal.flatMap(({ key, maturity, rate }): Move[] => {
    const earlierRate = earlierRates.get(key);
    return earlierRate === undefined ? [] : [{ maturity, rate, earlierRate, change: basisPointChange(rate, earlierRate)! }];
  });
  if (!moves.length) return "Sem dado para comparar os vencimentos prefixados neste intervalo.";
  const interval = COMPARISON_DISTANCES.find(([days]) => days === distance)![1];
  const largest = largestMove(moves);
  const largestSentence = `O maior movimento foi em ${shortMonthLabel(largest.maturity)}: de ${rateText(largest.earlierRate)} para ${rateText(largest.rate)}, ${movementText(largest.change)}.`;
  return `Em ${interval}, o juro prefixado ${directionText(moves)}. ${largestSentence} ${shapeSentence(day)}`;
}
