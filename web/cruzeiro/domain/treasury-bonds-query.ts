import { field, type Query } from "./query";
import type { HistoryPeriod } from "./rate-history";
import { parseChoice, ratePageQuery, requestedList, type DaySelection, type RatePageQuery } from "./rate-page-query";
import { BOND_PERIODS } from "./treasury-bond-history";
import { bondType, BOND_TYPES, type BondType, type TreasuryBond } from "./treasury-bonds";
import { COMPARISON_DISTANCES, type ComparisonDistance } from "./treasury-changes";
import { defaultBond, type DayBond } from "./treasury-day";

/** More lines than this can no longer be told apart on the chart of rates. */
export const MAX_COMPARED_BONDS = 4;
/** The chosen bond takes one of the places. */
export const MAX_OTHER_BONDS = MAX_COMPARED_BONDS - 1;

const PERIODS = Object.keys(BOND_PERIODS) as HistoryPeriod[];
const DISTANCES = COMPARISON_DISTANCES.map(([days]) => days);

/** The choices of the bonds page that do not depend on the quotes of the day. */
export type BondsChoices = { type: BondType; distance: ComparisonDistance; period: HistoryPeriod };

/** Read the choices in the address, each with the value the page opens with when it is absent or unknown. */
export function readBondsChoices(query: Query): BondsChoices {
  return {
    type: parseChoice(query, "type", BOND_TYPES, "prefixado"),
    distance: parseChoice(query, "distance", DISTANCES, "30"),
    period: parseChoice(query, "period", PERIODS, "1A"),
  };
}

/** The bond in the address when it is among those of the day and type, or the one the page opens with. */
export function chosenBond(query: Query, bonds: DayBond[]): DayBond | null {
  return bonds.find(({ key }) => key === field(query, "bond")) ?? defaultBond(bonds);
}

/** The bonds compared with the chosen one: quoted, of its type, and up to the limit. They stay while they have no quote on the day. */
export function comparedBonds(query: Query, chosen: DayBond, releaseBonds: TreasuryBond[]): TreasuryBond[] {
  if (!chosen.isQuoted) return [];
  return [...new Set(requestedList(query, "others"))]
    .filter((key) => key !== chosen.key)
    .flatMap((key) => releaseBonds.find((bond) => bond.key === key && bond.quoteDate !== null && bondType(bond.name) === chosen.type) ?? [])
    .slice(0, MAX_OTHER_BONDS);
}

/** The canonical address of the page. A field without a bond is left out. */
export function bondsPageQuery(selection: DaySelection, choices: BondsChoices, chosen: DayBond | null, others: TreasuryBond[]): RatePageQuery {
  const bonds: Record<string, string | string[]> = {};
  if (chosen) bonds.bond = chosen.key;
  if (others.length) bonds.others = others.map(({ key }) => key);
  return ratePageQuery(selection, [], { ...choices, ...bonds });
}
