import { basisPointChange, number } from "./numbers";
import type { CurveDay, CurveName } from "./rate-curve";

/** One DI contract as the full list of the day shows it. The change is in basis points since the published day before. */
export type ListedContract = { symbol: string; maturity: string; rate: number; change: number | null; contracts: number };

const COLUMNS = 3;

/** What the tooltip adds to a rate. The implied inflation is worked out from two contracts, so it has no count of its own. */
export function contractsNote(curve: CurveName, contracts: number | null | undefined): string {
  return curve === "implied" || contracts == null ? "" : ` · ${number(contracts, 0)} contratos`;
}

/** Every DI contract of a day by maturity, traded or not, in columns of the same length. */
export function contractColumns(day: CurveDay, dayBefore: CurveDay | undefined): ListedContract[][] {
  const earlierRates = new Map(dayBefore?.instruments.map(({ key, rate }) => [key, rate]));
  const listed = day.instruments
    .filter(({ key }) => key.startsWith("DI1"))
    .sort((first, second) => first.maturity.localeCompare(second.maturity))
    .map(({ key, maturity, rate, contracts }) => ({ symbol: key, maturity, rate, change: basisPointChange(rate, earlierRates.get(key)), contracts: contracts ?? 0 }));
  const length = Math.ceil(listed.length / COLUMNS);
  return Array.from({ length: COLUMNS }, (_, index) => listed.slice(index * length, (index + 1) * length));
}
