import { z } from "zod";
import type { Mart } from "../../server/snapshot";
import { parseBondKey, type TreasuryFlow } from "./treasury-bonds";

/** Columns explicitly released for the public Tesouro quote screens. */
export const TREASURY_QUOTE_COLUMNS = ["date", "bond", "maturity", "years_to_maturity", "yield", "buy_rate", "sell_price", "bond_type", "bond_key", "source"];
/** Columns read from the public retail-flow mart. */
export const TREASURY_FLOW_COLUMNS = ["date", "bond_key", "bond_family", "bond_type", "maturity", "sale_quantity", "sale_value", "sale_unit_price", "buyback_quantity", "buyback_value"];
/** Columns read from the open mart with one row per bond and trade date. */
export const TREASURY_BOND_DAY_COLUMNS = ["trade_date", "bond_key", "business_days", "first_quote_date"];
const date = z.preprocess((value) => (value instanceof Date ? value.toISOString().slice(0, 10) : value), z.iso.date());
const bondKey = z.string().refine((value) => parseBondKey(value) !== null, "Invalid public bond key");
const numeric = z.number().finite().nullable();
const quoteSchema = z.object({
  date,
  bond: z.string().min(1),
  maturity: date,
  years_to_maturity: z.number().finite(),
  yield: numeric,
  buy_rate: numeric,
  sell_price: numeric,
  bond_type: z.enum(["prefixado", "ipca_plus", "selic", "other"]),
  bond_key: bondKey,
  source: z.literal("tesouro_direto"),
});
const flowSchema = z.object({
  date,
  bond_key: bondKey,
  bond_family: z.string().min(1),
  bond_type: z.string().min(1),
  maturity: date,
  sale_quantity: numeric,
  sale_value: numeric,
  sale_unit_price: numeric,
  buyback_quantity: numeric,
  buyback_value: numeric,
});
const bondDaySchema = z.object({ trade_date: date, bond_key: bondKey, business_days: z.number().int(), first_quote_date: date });

/** What the bond mart adds to a quote: business days to maturity and the first day the bond was ever quoted. */
export type TreasuryBondDay = z.infer<typeof bondDaySchema>;
/** A validated quote from the public Tesouro slice. */
export type TreasuryQuote = z.infer<typeof quoteSchema>;
/** A validated flow with product metadata for bonds without a current quote. */
export type TreasuryFlowRow = TreasuryFlow & z.infer<typeof flowSchema>;

/** Accept only the fixed source and licence shape that the publisher releases for the curve. */
export function isTreasuryQuoteSlice(mart: Mart): boolean {
  return mart.name === "mart_yield_curve" && mart.redistribution === "derived" && mart.download === false && mart.inputs?.length === 1 && mart.inputs[0] === "tesouro_direto";
}

/** The flows are public only when both inputs are the open Tesouro retail datasets. */
export function isTreasuryFlowMart(mart: Mart): boolean {
  const inputs = mart.inputs ?? [];
  return (
    mart.name === "mart_treasury_flow_daily" &&
    mart.redistribution === "open" &&
    mart.download === true &&
    inputs.length === 2 &&
    inputs.includes("tesouro_sales") &&
    inputs.includes("tesouro_buybacks")
  );
}

/** The bond days are public only as the open table built from Tesouro Direto alone. */
export function isTreasuryBondDayMart(mart: Mart): boolean {
  return mart.name === "mart_treasury_bond_daily" && mart.redistribution === "open" && mart.download === true && mart.inputs?.length === 1 && mart.inputs[0] === "tesouro_direto";
}

/** Validate the bond days at the boundary. */
export function parseTreasuryBondDays(rows: Record<string, unknown>[]): TreasuryBondDay[] {
  return rows.map((row) => bondDaySchema.parse(row));
}

/** Exclude other sources before validating or preparing any quote for the public screens. */
export function parseTreasuryQuotes(rows: Record<string, unknown>[]): TreasuryQuote[] {
  return rows
    .filter((row) => row.source === "tesouro_direto")
    .map((row) => {
      const quote = quoteSchema.parse(row);
      if (parseBondKey(quote.bond_key)!.maturity !== quote.maturity) throw new Error(`Treasury quote maturity differs from key ${quote.bond_key}`);
      return quote;
    });
}

/** Validate the flow boundary and remove all columns the public screens do not use. */
export function parseTreasuryFlows(rows: Record<string, unknown>[]): TreasuryFlowRow[] {
  return rows.map((row) => {
    const flow = flowSchema.parse(row);
    if (parseBondKey(flow.bond_key)!.maturity !== flow.maturity) throw new Error(`Treasury flow maturity differs from key ${flow.bond_key}`);
    return flow;
  });
}

/** Equality predicate pushed into the Parquet scan before any row objects are built. */
export type TreasuryRowFilter = { column: "date" | "bond_key" | "trade_date"; value: string | Date };

/** Physical matches within a projected column, including Parquet dates decoded as Date objects. */
export function matchingTreasuryRows(values: ArrayLike<unknown>, expected: string | Date): number[] {
  const indexes: number[] = [];
  const target = expected instanceof Date ? expected.getTime() : expected;
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    const comparable = value instanceof Date ? value.getTime() : value;
    if (comparable === target) indexes.push(index);
  }
  return indexes;
}

/** Keep only the last quote identity per bond; numeric history columns are never read for this index. */
export function latestTreasuryQuotes(columns: Record<string, unknown[]>): TreasuryQuote[] {
  const latest = new Map<string, number>();
  for (let index = 0; index < columns.bond_key.length; index++) {
    if (columns.source[index] !== "tesouro_direto") continue;
    const key = String(columns.bond_key[index]);
    const previous = latest.get(key);
    if (previous !== undefined && treasuryDateValue(columns.date[previous]) > treasuryDateValue(columns.date[index])) continue;
    latest.set(key, index);
  }
  return parseTreasuryQuotes(
    [...latest].map(([key, index]) => ({
      date: columns.date[index],
      bond: columns.bond[index],
      bond_type: columns.bond_type[index],
      bond_key: key,
      maturity: parseBondKey(bondKey.parse(key))!.maturity,
      source: "tesouro_direto",
      years_to_maturity: 0,
      yield: null,
      buy_rate: null,
      sell_price: null,
    })),
  );
}

/** Every day with a Tesouro Direto quote, in order, from the same columns as the bond index. */
export function treasuryQuoteDays(columns: Record<string, unknown[]>): string[] {
  const days = new Set<number>();
  for (let index = 0; index < columns.date.length; index++) {
    if (columns.source[index] === "tesouro_direto") days.add(treasuryDateValue(columns.date[index]));
  }
  return [...days].sort((first, second) => first - second).map((day) => new Date(day).toISOString().slice(0, 10));
}

/** One identity per bond with retail flows, without reading any flow measurements or dates. */
export function treasuryFlowIdentities(columns: Record<string, unknown[]>): TreasuryFlowRow[] {
  const identities = new Map<string, unknown>();
  for (let index = 0; index < columns.bond_key.length; index++) {
    identities.set(String(columns.bond_key[index]), columns.bond_type[index]);
  }
  return parseTreasuryFlows(
    [...identities].map(([key, name]) => {
      const identity = parseBondKey(bondKey.parse(key))!;
      return {
        date: identity.maturity,
        bond_key: key,
        bond_family: identity.family,
        bond_type: name,
        maturity: identity.maturity,
        sale_quantity: null,
        sale_value: null,
        sale_unit_price: null,
        buyback_quantity: null,
        buyback_value: null,
      };
    }),
  );
}

function treasuryDateValue(value: unknown): number {
  return value instanceof Date ? value.getTime() : Date.parse(String(value));
}
