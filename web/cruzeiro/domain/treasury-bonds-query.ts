import { field, type Query } from "./query";
import { parseChoice, ratePageQuery, type DaySelection, type RatePageQuery } from "./rate-page-query";
import { BOND_PERIODS, type BondPeriod } from "./treasury-bond-history";
import { bondType, BOND_TYPES, type BondType, type TreasuryBond } from "./treasury-bonds";
import { COMPARISON_DISTANCES, type ComparisonDistance } from "./treasury-changes";
import { defaultBond, type DayBond } from "./treasury-day";

/** More lines than this can no longer be told apart on the chart of rates. */
export const MAX_COMPARED_BONDS = 4;
const MAX_OTHER_BONDS = MAX_COMPARED_BONDS - 1;
const NO_BONDS = "none";

const PERIODS = Object.keys(BOND_PERIODS) as BondPeriod[];
const DISTANCES = COMPARISON_DISTANCES.map(([days]) => days);

/** The choices of the bonds page that do not depend on the quotes of the day. */
export type BondsChoices = { type: BondType; distance: ComparisonDistance; period: BondPeriod };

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

function requestedOthers(query: Query): string[] {
  const address = field(query, "others");
  return address && address !== NO_BONDS ? [...new Set(address.split(","))] : [];
}

/** The bonds compared with the chosen one: quoted, of its type, and up to the limit. They stay while they have no quote on the day. */
export function comparedBonds(query: Query, chosen: DayBond, releaseBonds: TreasuryBond[]): TreasuryBond[] {
  if (!chosen.isQuoted) return [];
  return requestedOthers(query)
    .filter((key) => key !== chosen.key)
    .flatMap((key) => releaseBonds.find((bond) => bond.key === key && bond.quoteDate !== null && bondType(bond.name) === chosen.type) ?? [])
    .slice(0, MAX_OTHER_BONDS);
}

/** The `others` value with one more bond, or null when it is already there or no other fits. */
export function othersWith(query: Query, key: string): string | null {
  const others = requestedOthers(query);
  return others.includes(key) || others.length >= MAX_OTHER_BONDS ? null : [...others, key].join(",");
}

/** The `others` value without one bond, or null when it is already out. */
export function othersWithout(query: Query, key: string): string | null {
  const others = requestedOthers(query);
  return others.includes(key) ? others.filter((other) => other !== key).join(",") || NO_BONDS : null;
}

/** The canonical address of the page. A day without a bond leaves both bond fields out. */
export function bondsPageQuery(selection: DaySelection, choices: BondsChoices, chosen: DayBond | null, others: TreasuryBond[]): RatePageQuery {
  const bonds = chosen ? { bond: chosen.key, others: others.map(({ key }) => key) } : {};
  return ratePageQuery(selection, [], { ...choices, ...bonds } as Record<string, string | string[]>);
}
