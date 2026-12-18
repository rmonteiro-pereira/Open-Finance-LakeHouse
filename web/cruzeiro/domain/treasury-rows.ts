import { z } from "zod";
import type { Mart } from "../../server/snapshot";
import { parseBondKey, type TreasuryFlow } from "./treasury-bonds";

/** Columns explicitly released for the public Tesouro quote screens. */
export const TREASURY_QUOTE_COLUMNS = ["date", "bond", "maturity", "years_to_maturity", "yield", "buy_rate", "sell_price", "bond_type", "bond_key", "source"];
/** Columns read from the public retail-flow mart. */
export const TREASURY_FLOW_COLUMNS = ["date", "bond_key", "bond_family", "bond_type", "maturity", "sale_quantity", "sale_value", "sale_unit_price", "buyback_quantity", "buyback_value"];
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
