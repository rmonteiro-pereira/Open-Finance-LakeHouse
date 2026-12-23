import { z } from "zod";
import { isOpenMart, isSiteSlice, publishedDate, type PublishedTable } from "./published-table";
import type { CurveInstrument, CurveSource, CurveTerm } from "./rate-curve";
import { parseBondKey } from "./treasury-bonds";
import { isTreasuryBondDayMart, parseTreasuryCurveBonds, TREASURY_CURVE_BOND_COLUMNS, type TreasuryRowFilter } from "./treasury-rows";

type OnDay<Item> = Item & { day: string };
export type DatedTerm = OnDay<CurveTerm>;
export type DatedInstrument = OnDay<CurveInstrument>;

/** The two tables of a source, and the column that follows one bond or contract from day to day. */
type CurveTables = { terms: PublishedTable<DatedTerm>; instruments: PublishedTable<DatedInstrument>; keyColumn: TreasuryRowFilter["column"] };

/** Computed rates carry binary noise far below a millionth of a basis point, which must not decide which way a half goes. */
const COMPUTED_DECIMALS = 8;
function withoutNoise(rate: number | null): number | null {
  return rate === null ? null : Number(rate.toFixed(COMPUTED_DECIMALS));
}
const computedRate = z.number().finite().nullable().transform(withoutNoise);

const termSchema = z.object({
  trade_date: publishedDate,
  term_years: z.number().int(),
  term_date: publishedDate,
  nominal_rate: computedRate,
  real_rate: computedRate,
  implied_inflation: computedRate,
});

/** Every source has its rates at fixed terms in a table with these columns. */
function parseTerms(rows: Record<string, unknown>[]): DatedTerm[] {
  return rows
    .map((row) => termSchema.parse(row))
    .map((row) => ({ day: row.trade_date, years: row.term_years, date: row.term_date, nominal: row.nominal_rate, real: row.real_rate, implied: row.implied_inflation }));
}
const TERM_COLUMNS = Object.keys(termSchema.shape);

/** The families that pay interest every six months. */
const FAMILIES_WITH_COUPONS = ["NTN-F", "NTN-B"];

function parseBonds(rows: Record<string, unknown>[]): DatedInstrument[] {
  return parseTreasuryCurveBonds(rows).map((bond) => ({
    day: bond.trade_date,
    key: bond.bond_key,
    maturity: bond.maturity,
    rate: bond.rate,
    drawnOn: bond.drawn_on_curve,
    impliedInflation: withoutNoise(bond.implied_inflation),
    forwardRate: withoutNoise(bond.forward_rate),
    hasCoupons: FAMILIES_WITH_COUPONS.includes(parseBondKey(bond.bond_key)!.family),
    contracts: null,
  }));
}

/** DI1 fixes a nominal rate until its expiry, and DAP a rate above the inflation. */
const contractSchema = z.object({
  trade_date: publishedDate,
  symbol: z.string().regex(/^(DI1|DAP)[FGHJKMNQUVXZ]\d{2}$/),
  expiry: publishedDate,
  rate: z.number().finite(),
  // The reader gives whole numbers of 64 bits as BigInt.
  contracts_traded: z.coerce.number().int().nonnegative(),
  drawn_on_curve: z.enum(["nominal", "real"]).nullable(),
  implied_inflation: computedRate,
  forward_rate: computedRate,
});

function parseContracts(rows: Record<string, unknown>[]): DatedInstrument[] {
  return rows
    .map((row) => contractSchema.parse(row))
    .map((contract) => ({
      day: contract.trade_date,
      key: contract.symbol,
      maturity: contract.expiry,
      rate: contract.rate,
      drawnOn: contract.drawn_on_curve,
      impliedInflation: contract.implied_inflation,
      forwardRate: contract.forward_rate,
      hasCoupons: false,
      contracts: contract.contracts_traded,
    }));
}

/** B3's data and what is computed from it is only for the screen, so it is read in no other shape than the slice released for that. */
const FUTURES_SOURCE = "b3_deriv_quotes";

export const CURVE_TABLES: Record<CurveSource, CurveTables> = {
  di: {
    terms: { isPublished: (mart) => isSiteSlice(mart, "mart_rate_futures_curve_terms", FUTURES_SOURCE), columns: TERM_COLUMNS, parse: parseTerms },
    instruments: { isPublished: (mart) => isSiteSlice(mart, "mart_rate_futures_daily", FUTURES_SOURCE), columns: Object.keys(contractSchema.shape), parse: parseContracts },
    keyColumn: "symbol",
  },
  tesouro: {
    terms: { isPublished: (mart) => isOpenMart(mart, "mart_treasury_curve_terms", ["tesouro_direto"]), columns: TERM_COLUMNS, parse: parseTerms },
    instruments: { isPublished: isTreasuryBondDayMart, columns: TREASURY_CURVE_BOND_COLUMNS, parse: parseBonds },
    keyColumn: "bond_key",
  },
};
