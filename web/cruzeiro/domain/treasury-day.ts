import { bondCode, bondDisplayName, bondType, BOND_TYPE_NAMES, BOND_TYPES, parseBondKey, type BondType, type TreasuryBond } from "./treasury-bonds";
import type { TreasuryBondDay, TreasuryQuote } from "./treasury-rows";

const BUSINESS_DAYS_PER_YEAR = 252;
/** The page opens on the bond nearest to this term. */
const DEFAULT_YEARS = 5;

/** One bond on one day, with everything the bonds page says about it. */
export type DayBond = {
  key: string;
  type: BondType;
  name: string;
  code: string;
  maturity: string;
  hasCoupon: boolean;
  /** False for a bond that the Treasury sells without publishing a rate or a price. */
  isQuoted: boolean;
  rate: number | null;
  buyRate: number | null;
  price: number | null;
  businessDays: number | null;
  years: number | null;
  firstQuoteDate: string | null;
};

function compareText(first: string, second: string): number {
  if (first === second) return 0;
  return first < second ? -1 : 1;
}

function identityOf(key: string, productName: string, type: BondType) {
  const identity = parseBondKey(key)!;
  return { key, type, name: bondDisplayName(productName, identity.maturity), code: bondCode(identity), maturity: identity.maturity, hasCoupon: /Semestrais/.test(productName) };
}

function quotedBond(quote: TreasuryQuote, bondDay: TreasuryBondDay | undefined): DayBond[] {
  const type = bondType(quote.bond);
  if (!type) return [];
  const businessDays = bondDay?.business_days ?? null;
  return [
    {
      ...identityOf(quote.bond_key, quote.bond, type),
      isQuoted: true,
      rate: quote.yield,
      buyRate: quote.buy_rate,
      price: quote.sell_price,
      businessDays,
      years: businessDays === null ? quote.years_to_maturity : businessDays / BUSINESS_DAYS_PER_YEAR,
      firstQuoteDate: bondDay?.first_quote_date ?? null,
    },
  ];
}

/** Every bond quoted on one day, by product and maturity. The bond mart may be absent, and then the business days are not known. */
export function treasuryDay(quotes: TreasuryQuote[], bondDays: TreasuryBondDay[]): DayBond[] {
  const daysByBond = new Map(bondDays.map((row) => [row.bond_key, row]));
  return [...quotes]
    .sort((first, second) => compareText(first.bond, second.bond) || compareText(first.maturity, second.maturity))
    .flatMap((quote) => quotedBond(quote, daysByBond.get(quote.bond_key)));
}

/** The products of a day that no type of the page covers, so that a new one is noticed. */
export function unknownProducts(quotes: TreasuryQuote[]): string[] {
  return [...new Set(quotes.map((quote) => quote.bond).filter((name) => !bondType(name)))];
}

/** A bond that the Treasury sells without a quote. Its name keeps the word Tesouro. */
export function unquotedBond({ key, name }: TreasuryBond): DayBond | null {
  const type = bondType(name);
  if (!type) return null;
  const identity = identityOf(key, name, type);
  return { ...identity, name: `Tesouro ${identity.name}`, isQuoted: false, rate: null, buyRate: null, price: null, businessDays: null, years: null, firstQuoteDate: null };
}

/** The bonds of one type, from the first maturity to the last. */
export function bondsOfType(bonds: DayBond[], type: BondType): DayBond[] {
  return bonds.filter((bond) => bond.type === type).sort((first, second) => compareText(first.maturity, second.maturity));
}

/** The bond the page opens with: the one nearest to five years, without half-yearly coupons when there is one. */
export function defaultBond(bonds: DayBond[]): DayBond | null {
  const quoted = bonds.filter((bond) => bond.isQuoted);
  const zeroCoupon = quoted.filter((bond) => !bond.hasCoupon);
  const distance = (bond: DayBond) => Math.abs((bond.years ?? Infinity) - DEFAULT_YEARS);
  return [...(zeroCoupon.length ? zeroCoupon : quoted)].sort((first, second) => distance(first) - distance(second))[0] ?? null;
}

/** What the list of every bond says about one of them. The browser receives only this. */
export type ListedBond = Pick<DayBond, "key" | "name" | "code" | "maturity" | "isQuoted" | "rate" | "buyRate" | "price">;
/** The bonds of one type under its name. */
export type BondGroup = { type: BondType; name: string; bonds: ListedBond[] };

function listedBond({ key, name, code, maturity, isQuoted, rate, buyRate, price }: DayBond): ListedBond {
  return { key, name, code, maturity, isQuoted, rate, buyRate, price };
}

/** Every bond of a day by type, in two columns. A type starts the second column once the first holds half of the bonds. */
export function bondColumns(bonds: DayBond[]): [BondGroup[], BondGroup[]] {
  const columns: [BondGroup[], BondGroup[]] = [[], []];
  let count = 0;
  for (const type of BOND_TYPES) {
    const group = { type, name: BOND_TYPE_NAMES[type], bonds: bonds.filter((bond) => bond.type === type).map(listedBond) };
    if (!group.bonds.length) continue;
    columns[count < bonds.length / 2 ? 0 : 1].push(group);
    count += group.bonds.length;
  }
  return columns;
}

/** Row order is fixed on the wire so the list does not repeat eight field names for every bond. */
type ListedBondRow = [string, string, string, string, boolean, number | null, number | null, number | null];
export type BondColumnRows = { type: BondType; name: string; bonds: ListedBondRow[] }[][];

export function encodeBondColumns(columns: BondGroup[][]): BondColumnRows {
  return columns.map((groups) =>
    groups.map((group) => ({
      ...group,
      bonds: group.bonds.map(({ key, name, code, maturity, isQuoted, rate, buyRate, price }): ListedBondRow => [key, name, code, maturity, isQuoted, rate, buyRate, price]),
    })),
  );
}

export function decodeBondColumns(columns: BondColumnRows): BondGroup[][] {
  return columns.map((groups) =>
    groups.map((group) => ({
      ...group,
      bonds: group.bonds.map(([key, name, code, maturity, isQuoted, rate, buyRate, price]) => ({ key, name, code, maturity, isQuoted, rate, buyRate, price })),
    })),
  );
}
